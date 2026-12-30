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

package table

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/apache/iceberg-go/internal/uuid"
)

// ErrSnapshotHistoryIncomplete means a lookup missed in metadata that was
// loaded with only referenced snapshots. A context-aware scan can load history.
var ErrSnapshotHistoryIncomplete = errors.New("snapshot history is incomplete")

// ErrSnapshotHistoryChanged means the catalog returned a different metadata
// revision while loading history. Reload the table to start a new scan.
var ErrSnapshotHistoryChanged = errors.New("table changed while loading snapshot history")

// WithScanSnapshotHistoryLoader supplies full metadata for scans of a table
// loaded with only referenced snapshots. The loader must return the metadata
// and its location. Scans from this table share a successful same-revision
// result. The loader is called only when a historical scan needs it.
func WithScanSnapshotHistoryLoader(load func(context.Context, Identifier) (Metadata, string, error)) Option {
	return func(t *Table) {
		if load == nil {
			return
		}
		t.scanSnapshotHistory = &scanSnapshotHistory{
			fetch:      load,
			identifier: t.identifier,
			location:   t.metadataLocation,
			tableUUID:  t.metadata.TableUUID(),
		}
	}
}

type scanSnapshotHistory struct {
	fetch      func(context.Context, Identifier) (Metadata, string, error)
	identifier Identifier
	location   string
	tableUUID  uuid.UUID
	metadata   atomic.Pointer[Metadata]

	mu      sync.Mutex
	pending *snapshotHistoryRequest
}

type snapshotHistoryRequest struct {
	done     chan struct{}
	err      error
	canceled bool
}

func (h *scanSnapshotHistory) load(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		h.mu.Lock()
		if h.metadata.Load() != nil {
			h.mu.Unlock()

			return nil
		}
		if pending := h.pending; pending != nil {
			h.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-pending.done:
				// A caller with a live context can take over if the request
				// owner's deadline or cancellation interrupted the fetch.
				if pending.canceled {
					continue
				}

				return pending.err
			}
		}

		pending := &snapshotHistoryRequest{done: make(chan struct{})}
		h.pending = pending
		h.mu.Unlock()

		full, err := h.fetchRevision(ctx)

		h.mu.Lock()
		if err == nil {
			h.metadata.Store(&full)
		}
		pending.err = err
		pending.canceled = err != nil && ctx.Err() != nil
		h.pending = nil
		close(pending.done)
		h.mu.Unlock()

		return err
	}
}

func (h *scanSnapshotHistory) fetchRevision(ctx context.Context) (Metadata, error) {
	full, location, err := h.fetch(ctx, slices.Clone(h.identifier))
	if err != nil {
		return nil, fmt.Errorf("load full snapshot history: %w", err)
	}
	if full == nil || h.location == "" || location == "" {
		return nil, fmt.Errorf("%w: cannot verify the metadata revision for table %s",
			ErrSnapshotHistoryIncomplete, strings.Join(h.identifier, "."))
	}
	if err := validateTableUUID(h.identifier, h.tableUUID, full.TableUUID()); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSnapshotHistoryChanged, err)
	}
	if h.location != location {
		return nil, fmt.Errorf("%w: reload table %s and retry the scan",
			ErrSnapshotHistoryChanged, strings.Join(h.identifier, "."))
	}

	return full, nil
}
