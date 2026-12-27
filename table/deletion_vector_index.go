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
	"fmt"

	"github.com/apache/iceberg-go"
	iceberginternal "github.com/apache/iceberg-go/internal"
)

// buildDVIndex indexes deletion vectors by the data file path they reference.
// A missing reference must fail planning instead of silently exposing deleted
// rows. The spec also requires at most one DV per data file.
func buildDVIndex(dvEntries []iceberg.ManifestEntry) (map[string]iceberg.ManifestEntry, error) {
	dvIndex := make(map[string]iceberg.ManifestEntry, len(dvEntries))
	for _, del := range dvEntries {
		file := del.DataFile()
		ref := iceberginternal.BorrowedDataFileReferencedDataFile(file)
		if ref == nil || *ref == "" {
			return nil, fmt.Errorf("%w: deletion vector %q is missing referenced_data_file",
				ErrInvalidMetadata, file.FilePath())
		}
		if _, exists := dvIndex[*ref]; exists {
			return nil, fmt.Errorf("%w: can't index multiple deletion vectors for %s", ErrInvalidMetadata, *ref)
		}
		dvIndex[*ref] = del
	}

	return dvIndex, nil
}

// matchDVToData returns the deletion vector that applies to the given data
// entry, if any. A DV applies when the data file's sequence number is less
// than or equal to the DV's sequence number.
//
// SequenceNum reports the -1 sentinel when an entry's sequence number is
// unset (see manifest.go). Entries arrive here already inherited, so a
// committed ADDED entry always carries a real (>= 0) sequence number; an
// unset value comes from an EXISTING/DELETED entry missing its required
// explicit sequence number, or a not-yet-committed manifest. Such an
// indeterminate sequence number — on either side — is treated as "applies":
// comparing a real data sequence number against an unset DV sequence (-1)
// would never satisfy dataSeq <= -1 and would silently drop the DV,
// resurfacing deleted rows; an unset data sequence likewise satisfies
// -1 <= dvSeq for any known DV sequence.
func matchDVToData(
	dataEntry iceberg.ManifestEntry,
	dvIndex map[string]iceberg.ManifestEntry,
) ([]iceberg.DataFile, error) {
	dataFile := dataEntry.DataFile()
	dvEntry, ok := dvIndex[dataFile.FilePath()]
	if !ok {
		return nil, nil
	}
	// Skip older DVs before encoding either partition.
	if dvSeq := dvEntry.DataSequenceNumber(); dvSeq >= 0 && dataEntry.DataSequenceNumber() > dvSeq {
		return nil, nil
	}
	dvFile := dvEntry.DataFile()
	// A path reference alone does not make a DV applicable: the partition
	// spec and values must match the data file (Iceberg spec, Scan Planning).
	dvPartition := dataFilePartition(dvFile)
	dataPartition := dataFilePartition(dataFile)
	if dvFile.SpecID() != dataFile.SpecID() {
		return nil, fmt.Errorf("%w: deletion vector %s uses partition spec %d with partition %v, but data file %s uses partition spec %d with partition %v",
			ErrInvalidMetadata, dvFile.FilePath(), dvFile.SpecID(), dvPartition,
			dataFile.FilePath(), dataFile.SpecID(), dataPartition)
	}
	dataKey, err := canonicalPartitionKey(dataFile.SpecID(), dataPartition)
	if err != nil {
		return nil, fmt.Errorf("%w: data file %s partition: %w", ErrInvalidMetadata, dataFile.FilePath(), err)
	}
	dvKey, err := canonicalPartitionKey(dvFile.SpecID(), dvPartition)
	if err != nil {
		return nil, fmt.Errorf("%w: deletion vector %s partition: %w", ErrInvalidMetadata, dvFile.FilePath(), err)
	}
	// Skipping a mismatched DV would silently expose deleted rows.
	if dataKey != dvKey {
		return nil, fmt.Errorf("%w: deletion vector %s has partition %v, which does not match data file %s partition %v",
			ErrInvalidMetadata, dvFile.FilePath(), dvPartition, dataFile.FilePath(), dataPartition)
	}

	return []iceberg.DataFile{dvFile}, nil
}
