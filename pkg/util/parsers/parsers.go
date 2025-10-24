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
	named, err := reference.ParseNormalizedNamed(image)
	if err != nil {
		return "", "", "", err
	}

	// Get the repository name (already normalized by ParseNormalizedNamed)
	repoName := named.Name()

	// Extract tag and digest
	var tag, digest string

	// Check if the reference includes a tag
	if tagged, ok := named.(reference.Tagged); ok {
		tag = tagged.Tag()
	}

	// Check if the reference includes a digest
	if digested, ok := named.(reference.Digested); ok {
		digest = digested.Digest().String()
	}

	// If neither tag nor digest is specified, default to "latest"
	if tag == "" && digest == "" {
		tag = "latest"
	}

	return repoName, tag, digest, nil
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
