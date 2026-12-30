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
	"encoding/xml"
	"fmt"
	stdio "io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go/internal/schemes"
	"github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type deleteRequestPayload struct {
	XMLName xml.Name `xml:"Delete"`
	Quiet   bool     `xml:"Quiet"`
	Objects []struct {
		Key string `xml:"Key"`
	} `xml:"Object"`
}

const emptyDeleteResultXML = `<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`

type fakeS3DeleteServer struct {
	srv                *httptest.Server
	mu                 sync.Mutex
	batchSizes         []int
	deleteObjectsCalls atomic.Int64
	singleObjectCalls  atomic.Int64
}

func newFakeS3DeleteServer(t testing.TB, respond func(w http.ResponseWriter, r *http.Request, keys []string)) *fakeS3DeleteServer {
	t.Helper()

	f := &fakeS3DeleteServer{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
			f.deleteObjectsCalls.Add(1)

			var payload deleteRequestPayload
			if err := xml.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)

				return
			}
			assert.True(t, payload.Quiet, "DeleteObjects must request Quiet mode")

			keys := make([]string, len(payload.Objects))
			for i, obj := range payload.Objects {
				keys[i] = obj.Key
			}

			f.mu.Lock()
			f.batchSizes = append(f.batchSizes, len(keys))
			f.mu.Unlock()

			if respond != nil {
				respond(w, r, keys)

				return
			}

			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(emptyDeleteResultXML))

			return
		}

		f.singleObjectCalls.Add(1)
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(f.srv.Close)

	return f
}

func testS3Props(endpoint string, extra map[string]string) map[string]string {
	props := map[string]string{
		io.S3Region:          "us-east-1",
		io.S3AccessKeyID:     "test-access-key",
		io.S3SecretAccessKey: "test-secret-key",
		io.S3EndpointURL:     endpoint,
	}
	maps.Copy(props, extra)

	return props
}

func loadTestS3FileIO(t testing.TB, endpoint string, extra map[string]string) blobfs.FileIO {
	t.Helper()

	fsys, err := io.LoadFS(context.Background(), testS3Props(endpoint, extra), "s3://test-bucket/warehouse")
	require.NoError(t, err)

	fio, ok := fsys.(blobfs.FileIO)
	require.True(t, ok, "S3 FileIO must satisfy blobfs.FileIO")
	t.Cleanup(func() { _ = fio.Close() })

	return fio
}

func TestS3BulkDeleteBatching(t *testing.T) {
	t.Parallel()

	fake := newFakeS3DeleteServer(t, nil)
	fio := loadTestS3FileIO(t, fake.srv.URL, nil)

	paths := make([]string, 2500)
	for i := range paths {
		paths[i] = fmt.Sprintf("s3://test-bucket/data/file-%04d.parquet", i)
	}

	deleted, err := fio.DeleteFiles(context.Background(), paths)
	require.NoError(t, err)
	assert.Equal(t, paths, deleted)
	assert.EqualValues(t, 3, fake.deleteObjectsCalls.Load())
	assert.Zero(t, fake.singleObjectCalls.Load())

	fake.mu.Lock()
	sizes := append([]int(nil), fake.batchSizes...)
	fake.mu.Unlock()
	sort.Ints(sizes)
	assert.Equal(t, []int{500, 1000, 1000}, sizes)
}

func TestS3BulkDeleteResponses(t *testing.T) {
	t.Parallel()

	input := []string{
		"s3://test-bucket/data/a.parquet",
		"s3://test-bucket/data/b.parquet",
		"s3://test-bucket/data/c.parquet",
	}

	tests := []struct {
		name        string
		status      int
		body        string
		wantDeleted []string
		wantErr     string
	}{
		{
			name:   "partial AccessDenied",
			status: http.StatusOK,
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
				`<Error><Key>data/b.parquet</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error></DeleteResult>`,
			wantDeleted: []string{"s3://test-bucket/data/a.parquet", "s3://test-bucket/data/c.parquet"},
			wantErr:     "AccessDenied",
		},
		{
			name:   "NoSuchKey treated as deleted",
			status: http.StatusOK,
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
				`<Error><Key>data/b.parquet</Key><Code>NoSuchKey</Code><Message>Missing</Message></Error></DeleteResult>`,
			wantDeleted: input,
		},
		{
			name:   "mixed NoSuchKey and AccessDenied",
			status: http.StatusOK,
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
				`<Error><Key>data/a.parquet</Key><Code>NoSuchKey</Code></Error>` +
				`<Error><Key>data/b.parquet</Key><Code>AccessDenied</Code></Error></DeleteResult>`,
			wantDeleted: []string{"s3://test-bucket/data/a.parquet", "s3://test-bucket/data/c.parquet"},
			wantErr:     "AccessDenied",
		},
		{
			name:   "nil error key fails entire batch",
			status: http.StatusOK,
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
				`<Error><Code>InternalError</Code><Message>boom</Message></Error></DeleteResult>`,
			wantErr: "InternalError",
		},
		{
			name:   "unknown error key fails entire batch",
			status: http.StatusOK,
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
				`<Error><Key>data/other.parquet</Key><Code>AccessDenied</Code></Error></DeleteResult>`,
			wantErr: "unexpected key data/other.parquet",
		},
		{
			name:   "unknown error key with NoSuchKey still fails batch",
			status: http.StatusOK,
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
				`<Error><Key>data/other.parquet</Key><Code>NoSuchKey</Code></Error></DeleteResult>`,
			wantErr: "unexpected key data/other.parquet",
		},
		{
			name:    "HTTP 400 transport error",
			status:  http.StatusBadRequest,
			body:    `<Error><Code>InvalidRequest</Code><Message>bad request</Message></Error>`,
			wantErr: "InvalidRequest",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeS3DeleteServer(t, func(w http.ResponseWriter, _ *http.Request, _ []string) {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			})
			fio := loadTestS3FileIO(t, fake.srv.URL, nil)

			deleted, err := fio.DeleteFiles(context.Background(), input)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			if len(tt.wantDeleted) == 0 {
				assert.Empty(t, deleted)
			} else {
				assert.Equal(t, tt.wantDeleted, deleted)
			}
		})
	}
}

func TestS3BulkDeleteFallbackKeys(t *testing.T) {
	t.Parallel()

	var (
		mu            sync.Mutex
		objects       = make(map[string]struct{})
		batchKeys     []string
		perKeyDeletes []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
			var payload deleteRequestPayload
			if err := xml.NewDecoder(r.Body).Decode(&payload); err != nil {
				assert.NoError(t, err)
				http.Error(w, err.Error(), http.StatusBadRequest)

				return
			}
			mu.Lock()
			for _, obj := range payload.Objects {
				batchKeys = append(batchKeys, obj.Key)
				delete(objects, obj.Key)
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(emptyDeleteResultXML))

			return
		}

		key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			_, _ = stdio.Copy(stdio.Discard, r.Body)
			objects[key] = struct{}{}
			w.Header().Set("ETag", `"etag"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			if _, ok := objects[key]; !ok {
				w.WriteHeader(http.StatusNotFound)

				return
			}
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			perKeyDeletes = append(perKeyDeletes, key)
			delete(objects, key)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	t.Cleanup(srv.Close)

	fio := loadTestS3FileIO(t, srv.URL, nil)
	ctx := context.Background()

	preservedPath := "s3://test-bucket/dir/file\uFFFD"
	paths := []string{
		"s3://test-bucket/data/normal.parquet",
		"s3://test-bucket/data/file\nname.parquet",
		"s3://test-bucket/data/__0x20__file.parquet",
		"s3://test-bucket/   ",
		"s3://test-bucket/dir/file\uFFFF",
	}
	require.NoError(t, fio.WriteFile(ctx, preservedPath, []byte("keep")))
	for _, p := range paths {
		require.NoError(t, fio.WriteFile(ctx, p, []byte("x")))
	}

	deleted, err := fio.DeleteFiles(ctx, paths)
	require.NoError(t, err)
	assert.ElementsMatch(t, paths, deleted)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"data/normal.parquet"}, batchKeys)
	assert.Len(t, perKeyDeletes, 4)
	assert.Equal(t, map[string]struct{}{"dir/file\uFFFD": {}}, objects,
		"all targeted objects must be deleted while U+FFFD sibling remains intact")
}

func TestS3BulkDeleteCompatModeUsesPerKey(t *testing.T) {
	t.Parallel()

	fake := newFakeS3DeleteServer(t, nil)
	fio := loadTestS3FileIO(t, fake.srv.URL, map[string]string{io.S3CompatMode: "true"})

	paths := []string{"s3://test-bucket/data/a.parquet", "s3://test-bucket/data/b.parquet"}
	deleted, err := fio.DeleteFiles(context.Background(), paths)
	require.NoError(t, err)
	assert.Equal(t, paths, deleted)
	assert.Zero(t, fake.deleteObjectsCalls.Load(), "compat mode must not issue DeleteObjects")
	assert.EqualValues(t, 4, fake.singleObjectCalls.Load())
}

func TestS3BulkDeleteMultiBatchCancelAndConcurrency(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
		started     atomic.Int32
	)

	fake := newFakeS3DeleteServer(t, func(w http.ResponseWriter, _ *http.Request, _ []string) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		if started.Add(1) == 1 {
			cancel()
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(emptyDeleteResultXML))
	})
	fio := loadTestS3FileIO(t, fake.srv.URL, nil)

	paths := make([]string, 10*s3DeleteObjectsMaxKeys)
	for i := range paths {
		paths[i] = fmt.Sprintf("s3://test-bucket/data/file-%05d.parquet", i)
	}

	_, err := fio.DeleteFiles(ctx, paths)
	require.ErrorIs(t, err, context.Canceled)
	assert.LessOrEqual(t, int(maxInFlight.Load()), s3DeleteObjectsMaxConcurrency)
}

func TestS3BulkDeleteAfterClose(t *testing.T) {
	t.Parallel()

	fake := newFakeS3DeleteServer(t, nil)
	fio := loadTestS3FileIO(t, fake.srv.URL, nil)
	require.NoError(t, fio.Close())

	deleted, err := fio.DeleteFiles(context.Background(), []string{"s3://test-bucket/data/a.parquet"})
	require.Error(t, err)
	assert.Empty(t, deleted)
	assert.Zero(t, fake.deleteObjectsCalls.Load())
	assert.Zero(t, fake.singleObjectCalls.Load())
}

func TestS3BulkDeleteFallbackConcurrencyAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("bounded concurrency with partial failure and not-found", func(t *testing.T) {
		t.Parallel()

		var (
			inFlight    atomic.Int32
			maxInFlight atomic.Int32
			started     atomic.Int32
		)
		secondStarted := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				if strings.Contains(r.URL.Path, "file-05") {
					w.WriteHeader(http.StatusNotFound)

					return
				}
				w.Header().Set("Content-Length", "1")
				w.WriteHeader(http.StatusOK)

				return
			}
			if r.Method != http.MethodDelete {
				w.WriteHeader(http.StatusBadRequest)

				return
			}

			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)

			switch started.Add(1) {
			case 1:
				select {
				case <-secondStarted:
				case <-r.Context().Done():
				}
			case 2:
				close(secondStarted)
			}

			if strings.Contains(r.URL.Path, "file-03") {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`))

				return
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)

		fio := loadTestS3FileIO(t, srv.URL, nil)

		const n = s3FallbackDeleteMaxConcurrency + 8
		paths := make([]string, n)
		wantDeleted := make([]string, 0, n-1)
		for i := range n {
			paths[i] = fmt.Sprintf("s3://test-bucket/data/__0x20__file-%02d.parquet", i)
			if i != 3 {
				wantDeleted = append(wantDeleted, paths[i])
			}
		}

		deleted, err := fio.DeleteFiles(context.Background(), paths)
		require.Error(t, err)
		assert.ErrorContains(t, err, "AccessDenied")
		assert.Equal(t, wantDeleted, deleted)
		assert.GreaterOrEqual(t, int(maxInFlight.Load()), 2)
		assert.LessOrEqual(t, int(maxInFlight.Load()), s3FallbackDeleteMaxConcurrency)
	})

	t.Run("cancellation", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var (
			inFlight    atomic.Int32
			maxInFlight atomic.Int32
			started     atomic.Int32
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", "1")
				w.WriteHeader(http.StatusOK)

				return
			}

			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)

			if started.Add(1) == 1 {
				cancel()
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)

		fio := loadTestS3FileIO(t, srv.URL, nil)

		const n = s3FallbackDeleteMaxConcurrency * 2
		paths := make([]string, n)
		for i := range n {
			paths[i] = fmt.Sprintf("s3://test-bucket/data/__0x20__cancel-%02d.parquet", i)
		}

		_, err := fio.DeleteFiles(ctx, paths)
		require.ErrorIs(t, err, context.Canceled)
		assert.LessOrEqual(t, int(maxInFlight.Load()), s3FallbackDeleteMaxConcurrency)
	})
}

func BenchmarkS3DeleteFiles1000(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = stdio.Copy(stdio.Discard, r.Body)
		if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(emptyDeleteResultXML))

			return
		}
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusOK)

			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	b.Cleanup(srv.Close)

	ctx := context.Background()
	parsed, err := url.Parse("s3://test-bucket/warehouse")
	require.NoError(b, err)

	bucket, client, err := createS3Bucket(ctx, parsed, testS3Props(srv.URL, nil))
	require.NoError(b, err)
	b.Cleanup(func() { _ = bucket.Close() })

	extractor := blobfs.DefaultObjectLocationExtractor(parsed.Host, schemes.S3...)
	batched := blobfs.NewWithOptions(ctx, bucket, extractor, blobfs.WithBatchDeleter(newS3BatchDeleter(client, parsed.Host, bucket)))
	perKey := blobfs.New(ctx, bucket, extractor)

	paths := make([]string, 1000)
	for i := range paths {
		paths[i] = fmt.Sprintf("s3://test-bucket/data/file-%04d.parquet", i)
	}

	b.Run("DeleteObjectsBatch", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			deleted, err := batched.DeleteFiles(ctx, paths)
			if err != nil || len(deleted) != len(paths) {
				b.Fatalf("unexpected result: len=%d err=%v", len(deleted), err)
			}
		}
	})

	b.Run("PerKeyBucketDelete", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			deleted, err := perKey.DeleteFiles(ctx, paths)
			if err != nil || len(deleted) != len(paths) {
				b.Fatalf("unexpected result: len=%d err=%v", len(deleted), err)
			}
		}
	})
}
