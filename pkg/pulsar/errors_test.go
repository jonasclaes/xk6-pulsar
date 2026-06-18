package pulsar

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewPulsarError(t *testing.T) {
	err := NewPulsarError("test error")
	require.NotNil(t, err)
	assert.Equal(t, "test error", err.Message)
	assert.Equal(t, "PULSAR_ERROR", err.Code)
	assert.Equal(t, "PULSAR_ERROR: test error", err.Error())
}
