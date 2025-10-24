/*
Copyright 2015 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package parsers

import (
	"fmt"
	//  Import the crypto sha256 algorithm for the docker image parser to work
	_ "crypto/sha256"
	//  Import the crypto/sha512 algorithm for the docker image parser to work with 384 and 512 sha hashes
	_ "crypto/sha512"

	"github.com/distribution/reference"
	"github.com/robfig/cron/v3"
)

// ParseImageName parses a docker image string into three parts: repo, tag and digest.
// If both tag and digest are empty, a default image tag will be returned.
func ParseImageName(image string) (string, string, string, error) {
	// Parse the image reference using the distribution/reference library
	ref, err := reference.ParseAnyReference(image)
	if err != nil {
		return "", "", "", err
	}

	var repo, tag, digest string

	// Handle different reference types
	switch v := ref.(type) {
	case reference.Named:
		// Get the normalized repository name
		repo = v.Name()

		// Extract tag if present
		if tagged, ok := v.(reference.Tagged); ok {
			tag = tagged.Tag()
		}

		// Extract digest if present
		if digested, ok := v.(reference.Digested); ok {
			digest = digested.Digest().String()
		}

		// Apply default tag "latest" if neither tag nor digest is specified
		if tag == "" && digest == "" {
			tag = "latest"
		}

	case reference.Digested:
		// Reject bare digest references (64-byte hex strings)
		// These are not valid Docker image references
		return "", "", "", fmt.Errorf("invalid reference format")

	default:
		return "", "", "", fmt.Errorf("unsupported reference type: %T", ref)
	}

	return repo, tag, digest, nil
}

// ParseCronScheduleWithPanicRecovery safely parses a cron schedule, recovering from panics
// that can occur in cron.ParseStandard for malformed schedules like "TZ=0".
func ParseCronScheduleWithPanicRecovery(schedule string) (sched cron.Schedule, err error) {
	defer func() {
		if r := recover(); r != nil {
			sched = nil
			err = fmt.Errorf("invalid schedule format: %v", r)
		}
	}()

	sched, err = cron.ParseStandard(schedule)
	return
}
