//go:build conftests
// +build conftests

/*
Copyright 2026 The Dapr Authors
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

package conformance

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/search"
	searchopensearch "github.com/dapr/components-contrib/search/aws/opensearch"
	searchinmemory "github.com/dapr/components-contrib/search/in-memory"
	searchmeilisearch "github.com/dapr/components-contrib/search/meilisearch"
	confsearch "github.com/dapr/components-contrib/tests/conformance/search"
	"github.com/dapr/components-contrib/tests/conformance/utils"
)

func TestSearchConformance(t *testing.T) {
	const configPath = "../config/search/"

	_ = utils.LoadEnvVars(configPath + ".env")
	tc, err := NewTestConfiguration(filepath.Join(configPath, "tests.yml"))
	require.NoError(t, err)
	require.NotNil(t, tc)

	tc.TestFn = func(comp *TestComponent) func(t *testing.T) {
		return func(t *testing.T) {
			if searchShouldSkipComponent(t, comp.Component) {
				return
			}
			ParseConfigurationMap(t, comp.Config)
			props, err := loadComponentsAndProperties(t, filepath.Join(configPath, convertComponentNameToPath(comp.Component, comp.Profile)))
			require.NoErrorf(t, err, "error running search conformance test for component %s", comp.Component)
			searchConfig, err := confsearch.NewTestConfig(comp.Component, comp.Operations, comp.Config)
			require.NoErrorf(t, err, "error running search conformance test for component %s", comp.Component)
			searchComponent := loadSearchComponent(comp.Component)
			require.NotNil(t, searchComponent, "error running search conformance test for component %s", comp.Component)
			confsearch.ConformanceTests(t, props, searchComponent, searchConfig)
		}
	}

	tc.Run(t)
}

func searchShouldSkipComponent(t *testing.T, componentName string) bool {
	switch componentName {
	case "aws.opensearch":
		if os.Getenv("OPENSEARCH_ENDPOINT") == "" {
			t.Skip("Skipping OpenSearch search conformance test: OPENSEARCH_ENDPOINT environment variable not set")
			return true
		}
	case "meilisearch":
		if os.Getenv("MEILISEARCH_HOST") == "" {
			t.Skip("Skipping Meilisearch search conformance test: MEILISEARCH_HOST environment variable not set")
			return true
		}
	}
	return false
}

func loadSearchComponent(name string) search.Search {
	switch name {
	case "aws.opensearch":
		return searchopensearch.NewOpenSearch(testLogger)
	case "in-memory":
		return searchinmemory.NewInMemorySearch(testLogger)
	case "meilisearch":
		return searchmeilisearch.NewMeilisearch(testLogger)
	default:
		return nil
	}
}
