// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package s3

import (
	"context"
	"fmt"
	stdio "io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/io"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeAWS serves S3 objects and STS AssumeRoleWithWebIdentity, and records the
// role of every STS call.
type fakeAWS struct {
	*httptest.Server
	mu       sync.Mutex
	roles    []string
	lifetime time.Duration
}

func (f *fakeAWS) assumedRoles() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.roles)
}

// newFakeAWS points the default credential chain at a web identity token file
// and a fake STS, away from any real credentials.
func newFakeAWS(t *testing.T) *fakeAWS {
	t.Helper()
	f := &fakeAWS{lifetime: time.Hour}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/" {
			// Name the caller, so that tests can tell whose credentials were used.
			_, _ = fmt.Fprint(w, r.Header.Get("X-Amz-Security-Token"))

			return
		}
		role := r.FormValue("RoleArn")
		f.mu.Lock()
		f.roles = append(f.roles, role)
		expiration := time.Now().Add(f.lifetime).UTC().Format(time.RFC3339)
		f.mu.Unlock()
		_, _ = fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>
<AccessKeyId>key</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>%s</SessionToken>
<Expiration>%s</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`,
			role, expiration)
	}))
	t.Cleanup(f.Close)

	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); strings.HasPrefix(name, "AWS_") {
			t.Setenv(name, "")
		}
	}
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(token, []byte("jwt"), 0o600))
	t.Setenv("HOME", dir)
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ENDPOINT_URL_STS", f.URL)
	t.Setenv("AWS_ROLE_ARN", "arn:aws:iam::111111111111:role/a")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", token)

	return f
}

// read loads a FileIO, reads an object with it and returns the content.
func (f *fakeAWS) read(ctx context.Context, props map[string]string) (string, error) {
	all := map[string]string{io.S3EndpointURL: f.URL}
	maps.Copy(all, props)
	fs, err := io.LoadFS(ctx, all, "s3://bucket/key")
	if err != nil {
		return "", err
	}
	file, err := fs.Open(context.Background(), "s3://bucket/key")
	if err != nil {
		return "", err
	}
	defer file.Close()
	content, err := stdio.ReadAll(file)

	return string(content), err
}

func TestFileIOsShareAWSCredentials(t *testing.T) {
	f := newFakeAWS(t)

	// The first FileIO's context must not end the credentials with it.
	ctx, cancel := context.WithCancel(t.Context())
	_, err := f.read(ctx, nil)
	require.NoError(t, err)
	cancel()
	_, err = f.read(ctx, nil)
	require.ErrorIs(t, err, context.Canceled)

	for range 4 {
		_, err := f.read(t.Context(), nil)
		require.NoError(t, err)
	}
	assert.Len(t, f.assumedRoles(), 1)
}

func TestFileIOsShareAWSCredentialsConcurrently(t *testing.T) {
	f := newFakeAWS(t)

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			_, err := f.read(t.Context(), nil)
			assert.NoError(t, err)
		})
	}
	wg.Wait()
	assert.Len(t, f.assumedRoles(), 1)
}

func TestSharedAWSCredentialsAreRefreshed(t *testing.T) {
	f := newFakeAWS(t)
	f.lifetime = credentialsExpiryWindow / 2

	for range 3 {
		_, err := f.read(t.Context(), nil)
		require.NoError(t, err)
	}
	assert.Len(t, f.assumedRoles(), 3)
}

func TestAWSIdentitiesDoNotShareCredentials(t *testing.T) {
	f := newFakeAWS(t)
	const roleA, roleB = "arn:aws:iam::111111111111:role/a", "arn:aws:iam::222222222222:role/b"

	for range 2 {
		for _, role := range []string{roleA, roleB} {
			t.Setenv("AWS_ROLE_ARN", role)
			got, err := f.read(t.Context(), nil)
			require.NoError(t, err)
			assert.Equal(t, role, got)
		}
	}
	assert.Equal(t, []string{roleA, roleB}, f.assumedRoles())

	t.Run("static credentials in properties", func(t *testing.T) {
		for _, token := range []string{"vended-1", "vended-2"} {
			got, err := f.read(t.Context(), map[string]string{
				io.S3AccessKeyID: "key", io.S3SecretAccessKey: "secret", io.S3SessionToken: token,
			})
			require.NoError(t, err)
			assert.Equal(t, token, got)
		}
		assert.Len(t, f.assumedRoles(), 2)
	})

	t.Run("properties of the token client", func(t *testing.T) {
		for _, props := range []map[string]string{
			{io.S3Region: "eu-west-1"},
			{io.S3ConnectTimeout: "7s"},
		} {
			before := len(f.assumedRoles())
			_, err := f.read(t.Context(), props)
			require.NoError(t, err)
			assert.Len(t, f.assumedRoles(), before+1)
		}
	})

	t.Run("profile", func(t *testing.T) {
		before := len(f.assumedRoles())
		t.Setenv("AWS_ROLE_ARN", "")
		t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
		for _, role := range []string{roleA, roleB} {
			require.NoError(t, os.WriteFile(os.Getenv("AWS_CONFIG_FILE"), fmt.Appendf(nil,
				"[default]\nrole_arn = %s\nweb_identity_token_file = %s\n",
				role, filepath.Join(os.Getenv("HOME"), "token")), 0o600))
			for range 2 {
				got, err := f.read(t.Context(), nil)
				require.NoError(t, err)
				assert.Equal(t, role, got)
			}
		}
		assert.Len(t, f.assumedRoles(), before+2)
	})
}

// The SDK never refreshes credentials without an expiration, so sharing them
// would hide a rotation until the process restarts.
func TestAWSCredentialsWithoutExpirationAreNotReused(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a POSIX shell command")
	}
	f := newFakeAWS(t)
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	output := filepath.Join(os.Getenv("HOME"), "output")
	require.NoError(t, os.WriteFile(os.Getenv("AWS_CONFIG_FILE"),
		[]byte("[default]\ncredential_process = cat "+output+"\n"), 0o600))

	for _, token := range []string{"first", "second"} {
		require.NoError(t, os.WriteFile(output, fmt.Appendf(nil,
			`{"Version":1,"AccessKeyId":"key","SecretAccessKey":"secret","SessionToken":%q}`, token), 0o600))
		got, err := f.read(t.Context(), nil)
		require.NoError(t, err)
		assert.Equal(t, token, got)
	}
}

func TestSharedAWSCredentialsKeepProviderSources(t *testing.T) {
	newFakeAWS(t)

	plain, err := ParseAWSConfig(t.Context(), nil)
	require.NoError(t, err)
	shared, err := resolveS3AWSConfig(t.Context(), nil)
	require.NoError(t, err)

	want := plain.Credentials.(aws.CredentialProviderSource).ProviderSources()
	require.NotEmpty(t, want)
	assert.Equal(t, want, shared.Credentials.(aws.CredentialProviderSource).ProviderSources())
}
