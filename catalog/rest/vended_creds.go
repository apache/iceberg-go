// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package rest

import (
	"context"
	"errors"
	"fmt"
	"io"
	stdfs "io/fs"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/adlsauth"
	"github.com/apache/iceberg-go/internal/remotesigning"
	iceio "github.com/apache/iceberg-go/io"
	"golang.org/x/sync/semaphore"
)

// ErrVendedCredentialsExpired is returned when a cached FileIO's vended creds
// expired with no endpoint to renew them (as a scan plan's own creds), so the
// caller sees this instead of undiagnosable storage 403s.
var ErrVendedCredentialsExpired = fmt.Errorf("%w: vended storage credentials expired", ErrRESTError)

const (
	keyS3TokenExpiresAtMs = "s3.session-token-expires-at-ms"
	keyAdlsSasExpiresAtMs = "adls.sas-token-expires-at-ms"
	keyGcsOAuthExpiresAt  = "gcs.oauth2.token-expires-at"
	keyExpirationTime     = "expiration-time"

	defaultVendedCredentialsTTL          = 60 * time.Minute
	defaultVendedCredentialsExpiryBuffer = 5 * time.Minute

	// vendedCredentialsRetryTTL is the lifetime assumed after a renewal that
	// left an expired credential in use. The next renewal then happens after
	// half of it, instead of on every load.
	vendedCredentialsRetryTTL = time.Minute
)

// resolveStorageCredentials finds the best-matching credential for the given
// location using longest-prefix match, mirroring the Java and Python implementations.
func resolveStorageCredentials(creds []StorageCredential, location string) iceberg.Properties {
	index := matchingStorageCredentialIndex(creds, location)
	if index < 0 {
		return nil
	}

	return creds[index].Config
}

func matchingStorageCredentialIndex(creds []StorageCredential, location string) int {
	best := -1
	for i := range creds {
		if !strings.HasPrefix(location, creds[i].Prefix) {
			continue
		}
		if best == -1 || len(creds[i].Prefix) > len(creds[best].Prefix) {
			best = i
		}
	}

	return best
}

// needsPrefixScopedIO reports whether the credentials must be selected for
// every file path. A single credential that covers the metadata location is
// used for the whole table instead.
func needsPrefixScopedIO(creds []StorageCredential, metadataLocation string) bool {
	return len(creds) > 1 ||
		(len(creds) == 1 && matchingStorageCredentialIndex(creds, metadataLocation) < 0)
}

var credentialExpiryKeys = []string{
	keyS3TokenExpiresAtMs,
	keyGcsOAuthExpiresAt,
	keyExpirationTime,
}

// isCredentialExpiryKey reports whether key is one parseCredentialExpiry reads.
func isCredentialExpiryKey(key string) bool {
	return slices.Contains(credentialExpiryKeys, key) ||
		key == keyAdlsSasExpiresAtMs ||
		strings.HasPrefix(key, keyAdlsSasExpiresAtMs+".")
}

func parseCredentialExpiry(config iceberg.Properties) (time.Time, bool) {
	var earliest time.Time
	found := false
	for key, value := range config {
		if !isCredentialExpiryKey(key) {
			continue
		}

		ms, err := strconv.ParseInt(value, 10, 64)
		if err == nil && ms > 0 {
			expiresAt := time.UnixMilli(ms)
			if !found || expiresAt.Before(earliest) {
				earliest = expiresAt
				found = true
			}
		}
	}

	return earliest, found
}

type vendedCredentialRefresher struct {
	ioRegistry *iceio.Registry
	// Use a weighted semaphore with a single unit to use as an exclusive lock
	// but cancellation (via context) is supported. This is important as we do IO
	// while holding this lock and we want to allow others to cancel during acquisition.
	mu       *semaphore.Weighted
	cachedIO iceio.IO
	// ioCancel ends the context cachedIO was opened with. That context is the
	// refresher's own, detached from the caller that triggered the load, and
	// close is what cancels it. An IO superseded on renewal is left open with
	// its context alive, since callers that loaded it may still be using it.
	ioCancel  context.CancelFunc
	expiresAt time.Time
	issuedAt  time.Time

	identifier []string
	location   string
	props      iceberg.Properties
	// vended is the credential config resolved for location at table load. The
	// first IO's expiry is read from it alone, and each renewal's from the
	// credential that renewal fetched. props also carries catalog and table
	// config, whose expiries belong to other credentials or to an earlier vend.
	vended iceberg.Properties
	// credentials is populated for scan-plan IO, and for table IO when
	// needsPrefixScopedIO reports true. Unlike a table-load credential, which is
	// already resolved against the metadata location, these credentials must be
	// selected against every file path opened later.
	credentials []StorageCredential
	// baseProps are the properties without any vended credential. They are the
	// base for credentials selected per path, so a path that no credential
	// covers does not get the credential of the metadata location.
	baseProps iceberg.Properties

	fetchCreds func(ctx context.Context, ident []string) ([]StorageCredential, error)

	nowFunc func() time.Time // for testing
}

func (v *vendedCredentialRefresher) now() time.Time {
	if v.nowFunc != nil {
		return v.nowFunc()
	}

	return time.Now()
}

func (v *vendedCredentialRefresher) loadFS(ctx context.Context) (iceio.IO, error) {
	if err := v.mu.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer v.mu.Release(1)

	if v.cachedIO != nil && !v.needsRenewal() {
		return v.cachedIO, nil
	}

	var config iceberg.Properties
	vended := v.vended
	credentials := v.credentials
	switch {
	case v.cachedIO == nil:
		config = v.props
		// A single resolved credential can already be past its expiry by the
		// time we first use it, so check before building an IO we'd only hand
		// back 403s from. Plan credentials are resolved later, per location, by
		// prefixScopedIO and must not be rejected as one global credential set.
		if v.fetchCreds == nil && len(v.credentials) == 0 {
			expiresAt, ok := parseCredentialExpiry(config)
			if ok && v.now().After(expiresAt) {
				return nil, v.expiredError(expiresAt)
			}
		}
	case v.fetchCreds == nil:
		// Expired with no endpoint to renew from (plan-scoped creds). Fail loudly
		// rather than hand back an IO whose reads 403.
		return nil, v.expiredError(v.expiresAt)
	default:
		freshCreds, err := v.fetchCreds(ctx, v.identifier)
		if err != nil {
			return nil, fmt.Errorf("refresh vended credentials for %s: %w", v.location, err)
		}

		// Without fresh credentials the ones in use stay in place, and each of
		// them is still rejected once it is past its own expiry.
		if len(freshCreds) == 0 && len(v.credentials) > 0 {
			v.expiresAt = v.renewedExpiry(v.credentials)
			v.issuedAt = v.now()

			return v.cachedIO, nil
		}

		credentials = nil
		if needsPrefixScopedIO(freshCreds, v.location) {
			credentials = freshCreds
		}

		vended = resolveStorageCredentials(freshCreds, v.location)
		config = maps.Clone(v.props)
		mergeVendedCredentials(config, vended, v.location)
	}

	// The IO is cached and shared by every later caller, so it must not
	// inherit this caller's cancellation: a filesystem may keep the context it
	// is opened with (blobfs does, so every gocloud backend), and a cached IO
	// built on a per-operation context would fail every later operation with
	// context.Canceled once that context is done. The refresher owns the IO's
	// lifetime instead, through ioCancel. fetchCreds above still honours ctx.
	//
	// WithoutCancel keeps ctx's values, and the IO depends on them: the S3
	// factory takes its base AWS config from awsconfig.FromContext(ctx), so do
	// not replace this with context.Background(). The flip side is that the
	// first caller's request-scoped values stay attached to the shared IO.
	ioCtx, ioCancel := context.WithCancel(context.WithoutCancel(ctx))

	var (
		newIO     iceio.IO
		expiresAt time.Time
		issuedAt  = v.issuedAt
	)

	if len(credentials) > 0 {
		prefixIO := newPrefixScopedIO(ioCtx, v.baseProps, credentials)
		prefixIO.nowFunc = v.now
		prefixIO.ioRegistry = v.ioRegistry
		newIO = prefixIO
		// Expiry is enforced by prefixScopedIO against only the credential
		// selected for each object location. A refreshable IO is also renewed
		// as a whole before the first of its credentials expires.
		if v.fetchCreds != nil {
			expiresAt = v.earliestExpiry(credentials)
			if v.cachedIO != nil {
				expiresAt = v.renewedExpiry(credentials)
			}
			issuedAt = v.now()
		}
	} else {
		loaded, err := loadRegistryFS(ioCtx, v.ioRegistry, config, v.location)
		if err != nil {
			ioCancel()

			if v.cachedIO == nil {
				return nil, err
			}

			return nil, fmt.Errorf("load filesystem with refreshed credentials for %s: %w", v.location, err)
		}

		newIO = loaded
		expiresAt = v.expiresAtFrom(config, vended)
		issuedAt = v.now()
	}

	v.replaceIO(newIO, ioCancel)
	v.credentials = credentials
	v.expiresAt = expiresAt
	v.issuedAt = issuedAt

	return v.cachedIO, nil
}

// replaceIO installs io as the cached IO. The superseded IO is left open:
// callers that loaded it earlier may still be using it, and its credentials
// remain valid until their own expiry. Its cancel is dropped without being
// called on purpose: cancelling it would end the context those callers'
// operations still run on. The detached context has no parent to deregister
// from, so it is collected with the IO.
func (v *vendedCredentialRefresher) replaceIO(io iceio.IO, cancel context.CancelFunc) {
	v.cachedIO, v.ioCancel = io, cancel
}

func (v *vendedCredentialRefresher) expiredError(at time.Time) error {
	return fmt.Errorf("%w: %s expired at %s",
		ErrVendedCredentialsExpired, v.location, at.Format(time.RFC3339))
}

func (v *vendedCredentialRefresher) needsRenewal() bool {
	if v.fetchCreds != nil {
		return v.shouldRefresh()
	}

	return v.expired()
}

// expired reports whether the cached IO's credentials are past their expiry, with no safety buffer. A
// zero expiresAt means "never expires" — see expiresAtFromConfig.
func (v *vendedCredentialRefresher) expired() bool {
	return !v.expiresAt.IsZero() && v.now().After(v.expiresAt)
}

func (v *vendedCredentialRefresher) shouldRefresh() bool {
	if v.expiresAt.IsZero() {
		return false
	}

	return v.now().After(v.expiresAt.Add(-v.refreshBuffer()))
}

func (v *vendedCredentialRefresher) refreshBuffer() time.Duration {
	buffer := defaultVendedCredentialsExpiryBuffer
	if v.issuedAt.IsZero() {
		return buffer
	}

	half := max(v.expiresAt.Sub(v.issuedAt)/2, 0)
	if half < buffer {
		buffer = half
	}

	return buffer
}

// expiresAtFrom returns when the IO built from config expires. A refreshable
// IO takes the expiry of vended, the credential it was built with, or the
// default TTL without one: config's other expiries belong to other credentials
// or an earlier vend, and an already-passed one would refetch on every load.
func (v *vendedCredentialRefresher) expiresAtFrom(config, vended iceberg.Properties) time.Time {
	// No re-fetch to trigger, so the fallback TTL doesn't apply: without an
	// expiry in config, never expires.
	if v.fetchCreds == nil {
		exp, _ := parseCredentialExpiry(config)

		return exp
	}

	if exp, ok := parseCredentialExpiry(vended); ok {
		return exp
	}

	return v.now().Add(defaultVendedCredentialsTTL)
}

// earliestExpiry returns when the first of the credentials expires, or the
// default TTL when none of them has an expiry.
func (v *vendedCredentialRefresher) earliestExpiry(credentials []StorageCredential) time.Time {
	var earliest time.Time
	for _, credential := range credentials {
		exp, ok := parseCredentialExpiry(credential.Config)
		if ok && (earliest.IsZero() || exp.Before(earliest)) {
			earliest = exp
		}
	}
	if earliest.IsZero() {
		return v.now().Add(defaultVendedCredentialsTTL)
	}

	return earliest
}

// renewedExpiry returns the expiry to use after a renewal that leaves
// credentials in use. When one of them has already expired, renewing again
// right away would send a request on every load, so it is delayed instead.
func (v *vendedCredentialRefresher) renewedExpiry(credentials []StorageCredential) time.Time {
	expiresAt := v.earliestExpiry(credentials)
	if !expiresAt.After(v.now()) {
		return v.now().Add(vendedCredentialsRetryTTL)
	}

	return expiresAt
}

// close releases the cached IO. The refresher is unusable afterwards.
func (v *vendedCredentialRefresher) close() error {
	if err := v.mu.Acquire(context.Background(), 1); err != nil {
		return err
	}
	defer v.mu.Release(1)

	cachedIO, cancel := v.cachedIO, v.ioCancel
	v.cachedIO, v.ioCancel = nil, nil

	var err error
	if cachedIO != nil {
		err = closeOptionalIO(cachedIO)
	}

	if cancel != nil {
		cancel()
	}

	return err
}

// prefixScopedIO selects a plan or table credential using the actual object
// location passed to each operation. A single plan or table may cover metadata,
// data, and delete files in different storage prefixes, so resolving credentials
// once at plan creation or table load would be incorrect.
//
// It does not implement RenameIO, RenameNoReplaceIO, RemoveAllIO or MkdirAllIO,
// also when the filesystems it selects do.
type prefixScopedIO struct {
	ioRegistry  *iceio.Registry
	ctx         context.Context
	baseProps   iceberg.Properties
	credentials []StorageCredential

	mu          sync.Mutex
	filesystems map[string]iceio.IO
	closed      bool
	nowFunc     func() time.Time
}

// newPrefixScopedIO keeps ctx as given and opens every filesystem with it, so
// ctx bounds their lifetime. It does no detaching of its own: loadFS hands it
// the refresher-owned context, which close cancels.
func newPrefixScopedIO(ctx context.Context, baseProps iceberg.Properties, credentials []StorageCredential) *prefixScopedIO {
	return &prefixScopedIO{
		ctx:         ctx,
		baseProps:   maps.Clone(baseProps),
		credentials: slices.Clone(credentials),
		filesystems: make(map[string]iceio.IO),
	}
}

func (p *prefixScopedIO) Open(ctx context.Context, name string) (iceio.File, error) {
	fs, err := p.filesystemFor(name)
	if err != nil {
		return nil, err
	}

	return fs.Open(ctx, name)
}

func (p *prefixScopedIO) Remove(ctx context.Context, name string) error {
	fs, err := p.filesystemFor(name)
	if err != nil {
		return err
	}

	return fs.Remove(ctx, name)
}

func (p *prefixScopedIO) ReadFile(ctx context.Context, name string) (_ []byte, err error) {
	fs, err := p.filesystemFor(name)
	if err != nil {
		return nil, err
	}

	if readable, ok := fs.(iceio.ReadFileIO); ok {
		return readable.ReadFile(ctx, name)
	}

	f, err := fs.Open(ctx, name)
	if err != nil {
		return nil, err
	}
	defer internal.CheckedClose(f, &err)

	return io.ReadAll(f)
}

func (p *prefixScopedIO) Stat(ctx context.Context, name string) (_ stdfs.FileInfo, err error) {
	fs, err := p.filesystemFor(name)
	if err != nil {
		return nil, err
	}

	if statIO, ok := fs.(iceio.StatIO); ok {
		return statIO.Stat(ctx, name)
	}

	f, err := fs.Open(ctx, name)
	if err != nil {
		return nil, err
	}
	defer internal.CheckedClose(f, &err)

	return f.Stat()
}

func (p *prefixScopedIO) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	fs, err := p.writeFilesystemFor(name)
	if err != nil {
		return nil, err
	}

	return fs.Create(ctx, name)
}

func (p *prefixScopedIO) WriteFile(ctx context.Context, name string, content []byte) error {
	fs, err := p.writeFilesystemFor(name)
	if err != nil {
		return err
	}

	return fs.WriteFile(ctx, name, content)
}

func (p *prefixScopedIO) writeFilesystemFor(name string) (iceio.WriteFileIO, error) {
	fs, err := p.filesystemFor(name)
	if err != nil {
		return nil, err
	}

	writable, ok := fs.(iceio.WriteFileIO)
	if !ok {
		return nil, fmt.Errorf("%w: filesystem %T does not implement WriteFileIO", iceberg.ErrNotImplemented, fs)
	}

	return writable, nil
}

// WalkDir lists everything under root with the credential selected for root,
// also when a longer credential prefix covers a part of the tree.
func (p *prefixScopedIO) WalkDir(ctx context.Context, root string, fn stdfs.WalkDirFunc) error {
	fs, err := p.filesystemFor(root)
	if err != nil {
		return err
	}

	listable, ok := fs.(iceio.ListableIO)
	if !ok {
		return fmt.Errorf("%w: filesystem %T does not implement ListableIO", iceberg.ErrNotImplemented, fs)
	}

	return listable.WalkDir(ctx, root, fn)
}

// DeleteFiles groups the paths by the filesystem that serves them, because one
// bulk request can use only one credential and one bucket.
func (p *prefixScopedIO) DeleteFiles(ctx context.Context, paths []string) ([]string, error) {
	groups := make(map[string][]string)
	for _, path := range paths {
		key := scopedFilesystemKey(matchingStorageCredentialIndex(p.credentials, path), path)
		groups[key] = append(groups[key], path)
	}

	var (
		deleted []string
		errs    error
	)
	for _, group := range groups {
		groupDeleted, err := p.deleteGroup(ctx, group)
		deleted = append(deleted, groupDeleted...)
		errs = errors.Join(errs, err)
	}

	return deleted, errs
}

// deleteGroup deletes paths that are all served by the same filesystem.
func (p *prefixScopedIO) deleteGroup(ctx context.Context, paths []string) ([]string, error) {
	fs, err := p.filesystemFor(paths[0])
	if err != nil {
		return nil, fmt.Errorf("failed to delete %d files such as %s: %w", len(paths), paths[0], err)
	}

	if bulk, ok := fs.(iceio.BulkRemovableIO); ok {
		return bulk.DeleteFiles(ctx, paths)
	}

	var (
		deleted []string
		errs    error
	)
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return deleted, errors.Join(errs, err)
		}
		if err := fs.Remove(ctx, path); err != nil && !errors.Is(err, stdfs.ErrNotExist) {
			errs = errors.Join(errs, fmt.Errorf("failed to delete %s: %w", path, err))

			continue
		}
		deleted = append(deleted, path)
	}

	return deleted, errs
}

func (p *prefixScopedIO) filesystemFor(name string) (iceio.IO, error) {
	credentialIndex := matchingStorageCredentialIndex(p.credentials, name)
	key := scopedFilesystemKey(credentialIndex, name)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()

		return nil, errors.New("prefix-scoped IO is closed")
	}
	if credentialIndex >= 0 {
		if expiresAt, ok := parseCredentialExpiry(p.credentials[credentialIndex].Config); ok &&
			p.now().After(expiresAt) {
			p.mu.Unlock()

			return nil, fmt.Errorf("%w: %s expired at %s",
				ErrVendedCredentialsExpired, name, expiresAt.Format(time.RFC3339))
		}
	}
	if fs, ok := p.filesystems[key]; ok {
		p.mu.Unlock()

		return fs, nil
	}
	p.mu.Unlock()

	props := p.propertiesForLocation(name)

	fs, err := loadRegistryFS(p.ctx, p.ioRegistry, props, name)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()

		closeErr := closeOptionalIO(fs)
		if closeErr != nil {
			return nil, errors.Join(errors.New("prefix-scoped IO is closed"), closeErr)
		}

		return nil, errors.New("prefix-scoped IO is closed")
	}
	if existing, ok := p.filesystems[key]; ok {
		p.mu.Unlock()

		if err := closeOptionalIO(fs); err != nil {
			return nil, err
		}

		return existing, nil
	}
	p.filesystems[key] = fs
	p.mu.Unlock()

	return fs, nil
}

func (p *prefixScopedIO) now() time.Time {
	if p.nowFunc != nil {
		return p.nowFunc()
	}

	return time.Now()
}

func (p *prefixScopedIO) propertiesForLocation(name string) iceberg.Properties {
	credentialIndex := matchingStorageCredentialIndex(p.credentials, name)
	props := make(iceberg.Properties, len(p.baseProps))
	maps.Copy(props, p.baseProps)
	if credentialIndex >= 0 {
		mergeVendedCredentials(props, p.credentials[credentialIndex].Config, name)
	}

	return props
}

// mergeVendedCredentials layers vended storage credential properties over
// config, the properties an IO for location is built from. Every site that
// merges storage credentials goes through here. Properties the credential
// does not vend are kept, so user and catalog config fill in around it.
//
// Two cases also remove properties:
//
//   - A vended S3 access key drops the base session token and its expiry. An
//     STS session token only works with the key pair it was issued with, so a
//     token left from the base config would get the read a 403. A token and
//     expiry vended with the key are copied back in below.
//   - A nonempty adls.token drops the credentials the Azure FileIO selects
//     ahead of the token, which would shadow it and get the read a 403; see
//     adlsauth.ClearTokenShadowingCredentials. config is always a copy built
//     for one IO, and the Azure FileIO serves only location's storage account,
//     so the removals cannot reach another account's IO. This keys on a
//     nonempty value rather than presence: the Azure FileIO skips an empty
//     adls.token, so clearing for one would discard working credentials.
func mergeVendedCredentials(config, credentialConfig iceberg.Properties, location string) {
	if _, ok := credentialConfig[iceio.S3AccessKeyID]; ok {
		delete(config, iceio.S3SessionToken)
		delete(config, keyS3TokenExpiresAtMs)
	}

	if credentialConfig[iceio.ADLSToken] != "" {
		if acct, ok := adlsauth.AccountFor(location); ok {
			adlsauth.ClearTokenShadowingCredentials(config, acct)
		}
	}

	maps.Copy(config, credentialConfig)
	// Keep explicit vended signer tokens distinct from ambient catalog auth.
	if token, ok := credentialConfig[keyOauthToken]; ok {
		config[remotesigning.TokenProperty] = token
	}
}

func scopedFilesystemKey(credentialIndex int, location string) string {
	parsed, err := url.Parse(location)
	if err != nil {
		return fmt.Sprintf("%d:%s", credentialIndex, location)
	}

	// The key must name everything a filesystem is bound to. An Azure IO serves
	// one container@host authority, and url.URL.Host leaves out the container.
	authority := parsed.Host
	if parsed.User != nil {
		authority = parsed.User.Username() + "@" + authority
	}

	return fmt.Sprintf("%d:%s://%s", credentialIndex, parsed.Scheme, authority)
}

func closeOptionalIO(fs iceio.IO) error {
	if closer, ok := fs.(interface{ Close() error }); ok {
		return closer.Close()
	}

	return nil
}

func (p *prefixScopedIO) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()

		return nil
	}
	p.closed = true
	filesystems := p.filesystems
	p.filesystems = nil
	p.mu.Unlock()

	var closeErr error
	for _, fs := range filesystems {
		closeErr = errors.Join(closeErr, closeOptionalIO(fs))
	}

	return closeErr
}

// loadRegistryFS preserves the global registry when none is configured.
func loadRegistryFS(ctx context.Context, registry *iceio.Registry, props iceberg.Properties, location string) (iceio.IO, error) {
	if registry == nil {
		return iceio.LoadFS(ctx, props, location)
	}

	return registry.LoadFS(ctx, props, location)
}

// loadRegistryFSFunc preserves the global registry for lazy loads when none is configured.
func loadRegistryFSFunc(registry *iceio.Registry, props iceberg.Properties, location string) func(context.Context) (iceio.IO, error) {
	return func(ctx context.Context) (iceio.IO, error) {
		fs, err := loadRegistryFS(ctx, registry, props, location)
		if err != nil {
			return nil, fmt.Errorf("failed to load metadata file at %s: %w", location, err)
		}

		return fs, nil
	}
}
