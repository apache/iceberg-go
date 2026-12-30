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

package s3

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"gocloud.dev/blob"
	"gocloud.dev/gcerrors"
	"golang.org/x/sync/errgroup"
)

const (
	// s3DeleteObjectsMaxKeys is the hard per-request object limit enforced by
	// the S3 DeleteObjects API.
	s3DeleteObjectsMaxKeys = 1000

	// s3DeleteObjectsMaxConcurrency bounds concurrent DeleteObjects requests
	// for multi-batch deletions.
	s3DeleteObjectsMaxConcurrency = 8

	// s3FallbackDeleteMaxConcurrency bounds concurrent per-key fallback deletes.
	s3FallbackDeleteMaxConcurrency = 16
)

func newS3BatchDeleter(client *s3.Client, bucketName string, bucket *blob.Bucket) blobfs.BatchDeleter {
	return func(ctx context.Context, keys []string) ([]string, error) {
		if len(keys) == 0 {
			return nil, nil
		}

		if err := ctx.Err(); err != nil {
			return nil, err
		}

		batchKeys, fallbackKeys := partitionDeleteKeys(keys)
		if len(fallbackKeys) == 0 {
			return deleteObjectsBatches(ctx, client, bucketName, batchKeys)
		}
		if len(batchKeys) == 0 {
			return deleteFallbackKeys(ctx, bucket, fallbackKeys)
		}

		batchDeleted, batchErr := deleteObjectsBatches(ctx, client, bucketName, batchKeys)
		fallbackDeleted, fallbackErr := deleteFallbackKeys(ctx, bucket, fallbackKeys)

		deleted := make([]string, 0, len(batchDeleted)+len(fallbackDeleted))
		deleted = append(deleted, batchDeleted...)
		deleted = append(deleted, fallbackDeleted...)

		return deleted, errors.Join(batchErr, fallbackErr)
	}
}

// needsPerKeyDelete reports whether key must fall back to s3blob's per-key
// Delete instead of raw S3 DeleteObjects. s3blob.escapeKey rewrites control
// characters (< 0x20), "../", and literal "__0x..." sequences so raw
// DeleteObjects would target the wrong physical key; XML 1.0 forbids U+FFFE
// and U+FFFF (which smithy-go rewrites to U+FFFD in DeleteObjects XML); and
// whitespace-only keys fail S3 directory bucket DeleteObjects with HTTP 400.
func needsPerKeyDelete(key string) bool {
	if strings.TrimSpace(key) == "" || !utf8.ValidString(key) {
		return true
	}
	if strings.Contains(key, "../") || strings.Contains(key, "__0x") {
		return true
	}
	if strings.ContainsRune(key, '\uFFFE') || strings.ContainsRune(key, '\uFFFF') {
		return true
	}
	for i := range len(key) {
		if key[i] < 0x20 {
			return true
		}
	}

	return false
}

func partitionDeleteKeys(keys []string) (batchKeys, fallbackKeys []string) {
	for i, k := range keys {
		if !needsPerKeyDelete(k) {
			continue
		}

		batchKeys = make([]string, i, len(keys)-1)
		copy(batchKeys, keys[:i])
		fallbackKeys = append(fallbackKeys, k)
		for _, rest := range keys[i+1:] {
			if needsPerKeyDelete(rest) {
				fallbackKeys = append(fallbackKeys, rest)
			} else {
				batchKeys = append(batchKeys, rest)
			}
		}

		return batchKeys, fallbackKeys
	}

	return keys, nil
}

func deleteFallbackKey(ctx context.Context, bucket *blob.Bucket, key string) (bool, error) {
	if err := bucket.Delete(ctx, key); err != nil {
		if gcerrors.Code(err) == gcerrors.NotFound {
			return true, nil
		}

		return false, fmt.Errorf("failed to delete %s: %w", key, err)
	}

	return true, nil
}

func deleteFallbackKeys(ctx context.Context, bucket *blob.Bucket, keys []string) ([]string, error) {
	if len(keys) == 1 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		deleted, err := deleteFallbackKey(ctx, bucket, keys[0])
		if deleted {
			return keys, nil
		}

		return nil, err
	}

	type keyResult struct {
		deleted bool
		err     error
	}

	results := make([]keyResult, len(keys))

	var (
		canceledOnce atomic.Bool
		g            errgroup.Group
	)
	g.SetLimit(s3FallbackDeleteMaxConcurrency)

	for i, key := range keys {
		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				if canceledOnce.CompareAndSwap(false, true) {
					results[i].err = err
				}

				return nil
			}

			results[i].deleted, results[i].err = deleteFallbackKey(ctx, bucket, key)

			return nil
		})
	}
	_ = g.Wait()

	deleted := make([]string, 0, len(keys))
	var errs []error
	for i, res := range results {
		if res.deleted {
			deleted = append(deleted, keys[i])
		}
		if res.err != nil {
			errs = append(errs, res.err)
		}
	}

	return deleted, errors.Join(errs...)
}

func deleteObjectsBatches(ctx context.Context, client *s3.Client, bucket string, keys []string) ([]string, error) {
	if len(keys) <= s3DeleteObjectsMaxKeys {
		return deleteObjectsBatch(ctx, client, bucket, keys)
	}

	type batchResult struct {
		deleted []string
		err     error
	}

	batches := slices.Collect(slices.Chunk(keys, s3DeleteObjectsMaxKeys))
	results := make([]batchResult, len(batches))

	var (
		canceledOnce atomic.Bool
		g            errgroup.Group
	)
	g.SetLimit(s3DeleteObjectsMaxConcurrency)

	for i, batch := range batches {
		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				if canceledOnce.CompareAndSwap(false, true) {
					results[i].err = err
				}

				return nil
			}

			results[i].deleted, results[i].err = deleteObjectsBatch(ctx, client, bucket, batch)

			return nil
		})
	}
	_ = g.Wait()

	deleted := make([]string, 0, len(keys))
	var errs []error
	for _, res := range results {
		deleted = append(deleted, res.deleted...)
		if res.err != nil {
			errs = append(errs, res.err)
		}
	}

	return deleted, errors.Join(errs...)
}

func deleteObjectsBatch(ctx context.Context, client *s3.Client, bucket string, keys []string) ([]string, error) {
	objects := make([]s3types.ObjectIdentifier, len(keys))
	for i, key := range keys {
		objects[i] = s3types.ObjectIdentifier{Key: aws.String(key)}
	}

	out, err := client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: aws.String(bucket),
		Delete: &s3types.Delete{
			Objects: objects,
			Quiet:   aws.Bool(true),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to delete %d objects from bucket %q: %w", len(keys), bucket, err)
	}

	if out == nil || len(out.Errors) == 0 {
		return keys, nil
	}

	batchSet := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		batchSet[k] = struct{}{}
	}

	failed := make(map[string]struct{}, len(out.Errors))
	var errs []error
	unknownKeyFailure := false

	for _, e := range out.Errors {
		detail := formatDeleteErrorDetail(e)
		if e.Key == nil || *e.Key == "" {
			unknownKeyFailure = true
			errs = append(errs, fmt.Errorf("failed to delete object in bucket %q: %s", bucket, detail))

			continue
		}

		key := *e.Key
		if _, inBatch := batchSet[key]; !inBatch {
			unknownKeyFailure = true
			errs = append(errs, fmt.Errorf("failed to delete unexpected key %s: %s", key, detail))

			continue
		}

		if aws.ToString(e.Code) == "NoSuchKey" {
			continue
		}

		failed[key] = struct{}{}
		errs = append(errs, fmt.Errorf("failed to delete %s: %s", key, detail))
	}

	if unknownKeyFailure {
		return nil, errors.Join(errs...)
	}

	deleted := make([]string, 0, len(keys)-len(failed))
	for _, k := range keys {
		if _, isFailed := failed[k]; !isFailed {
			deleted = append(deleted, k)
		}
	}

	return deleted, errors.Join(errs...)
}

func formatDeleteErrorDetail(e s3types.Error) string {
	code := aws.ToString(e.Code)
	msg := aws.ToString(e.Message)
	switch {
	case code != "" && msg != "":
		return code + ": " + msg
	case code != "":
		return code
	case msg != "":
		return msg
	default:
		return "unknown error"
	}
}
