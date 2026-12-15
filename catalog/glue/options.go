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

package glue

import (
	"github.com/apache/iceberg-go/io"
	"github.com/aws/aws-sdk-go-v2/aws"
)

type AWSProperties map[string]string

type Option func(*options)

// WithName sets the logical name of this Glue catalog.
func WithName(name string) Option {
	return func(o *options) {
		o.name = name
	}
}

// WithAWSConfig sets the AWS configuration for the catalog.
func WithAWSConfig(cfg aws.Config) Option {
	return func(o *options) {
		cfgCopy := cfg.Copy()
		o.awsConfig = &cfgCopy
	}
}

func WithAWSProperties(props AWSProperties) Option {
	return func(o *options) {
		o.awsProperties = props
	}
}

// WithIORegistry selects the FileIO factories used by this Glue catalog.
// A nil registry uses the global default. The registry is shared, not copied,
// so subsequent Register and Unregister calls affect this catalog.
func WithIORegistry(registry *io.Registry) Option {
	return func(o *options) { o.ioRegistry = registry }
}

type options struct {
	name          string
	awsConfig     *aws.Config
	awsProperties AWSProperties

	ioRegistry *io.Registry
}
