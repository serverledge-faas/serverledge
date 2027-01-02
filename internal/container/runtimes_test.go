package container

import (
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// imagesWith returns the images of the runtimes with the given configuration file.
func imagesWith(t *testing.T, yaml string) (map[string]string, error) {
	t.Helper()
	viper.SetConfigType("yaml")
	require.NoError(t, viper.ReadConfig(strings.NewReader(yaml)))
	t.Cleanup(func() { _ = viper.ReadConfig(strings.NewReader("")) })
	return configuredImages()
}

func TestConfiguredImages(t *testing.T) {
	const python, sklearn = "grussorusso/serverledge-python314", "grussorusso/serverledge-python314sklearn"
	for yaml, want := range map[string][2]string{
		"":                                       {python + ":" + DefaultImagesTag, sklearn + ":" + DefaultImagesTag},
		"factory.images.tag: latest":             {python + ":latest", sklearn + ":latest"},
		"factory.images.tag: 2027-01":            {python + ":2027-01", sklearn + ":2027-01"},
		"factory:\n  images:\n    tag: \"1.10\"": {python + ":1.10", sklearn + ":1.10"},
		"runtimes.python314.image: localhost:5000/py:3": {"localhost:5000/py:3", sklearn + ":" + DefaultImagesTag},
		"runtimes:\n  python314:\n    image: my/py":     {"my/py", sklearn + ":" + DefaultImagesTag},
		"runtimes:": {python + ":" + DefaultImagesTag, sklearn + ":" + DefaultImagesTag},
		"factory.images.tag: v2\nruntimes:\n  python314:\n    image: my/py": {"my/py", sklearn + ":v2"},
	} {
		images, err := imagesWith(t, yaml)
		require.NoError(t, err, yaml)
		assert.Equal(t, want[0], images["python314"], yaml)
		assert.Equal(t, want[1], images["python314sklearn"], yaml)
		assert.Len(t, images, len(RuntimeToInfo), yaml)
	}
}

func TestConfiguredImagesErrors(t *testing.T) {
	for yaml, want := range map[string]string{
		"factory.images.tag: 1.10":                      "between quotes",
		"factory.images.tag: 2027":                      "between quotes",
		"factory.images.tag: \"a b\"":                   "invalid factory.images.tag",
		"factory.images.tag: \"\"":                      "invalid factory.images.tag",
		"runtimes:\n  python31:\n    image: my/py":      "unknown runtime",
		"runtimes:\n  python314:\n    imagee: my/py":    "only runtimes.python314.image",
		"runtimes:\n  python314:\n    image: \"my py\"": "invalid runtimes.python314.image",
		"runtimes:\n  python314:\n    image:":           "runtimes.python314.image",
		"runtimes:\n  python314: my/py":                 "only runtimes.python314.image",
		"runtimes: my/py":                               "names of the runtimes",
	} {
		_, err := imagesWith(t, yaml)
		assert.ErrorContains(t, err, want, yaml)
	}
}

func TestConfigureRuntimes(t *testing.T) {
	saved := RuntimeToInfo
	RuntimeToInfo = map[string]RuntimeInfo{}
	for k, v := range saved {
		RuntimeToInfo[k] = v
	}
	t.Cleanup(func() { RuntimeToInfo = saved })

	_, err := imagesWith(t, "factory.images.tag: v2")
	require.NoError(t, err)
	require.NoError(t, ConfigureRuntimes())
	want := saved["python314"]
	want.Image = "grussorusso/serverledge-python314:v2"
	assert.Equal(t, want, RuntimeToInfo["python314"], "only the image changes")
}
