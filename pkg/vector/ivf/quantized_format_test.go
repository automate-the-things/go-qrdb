<serena.repl.api.fs_api.FileContent object at 0x789796eb3d10>

package ivf

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api"
)

// The fixture is an index whose configuration asks for quantization and whose
// lists hold whole vectors. It is refused by name, and the index stays as it was.
func TestQuantizedIndex_WholeVectorFileRefused(t *testing.T) {
	index, err := NewIndex(DefaultConfig(quantizedTestDims))
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	err = index.Load(filepath.Join("testdata", "whole_vectors_quantization_set.json"))
	refused, ok := errors.AsType[*api.IVFConfigValidationError](err)
	if !ok {
		t.Fatalf("Load = %v, want an *api.IVFConfigValidationError", err)
	}
	if !strings.Contains(refused.Message, "whole vectors") {
		t.Errorf("the refusal reads %q, want it to name the whole vectors", refused.Message)
	}
	if index.IsTrained() || index.Size() != 0 {
		t.Error("a refused Load changed the index")
	}
}
