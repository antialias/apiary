package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestAgyModelsContextLengthAndFiltering(t *testing.T) {
	withClassRows(t, "preferred",
		registryEntry{Class: "custom", Display: "Custom", ContextWindow: 65536},
		registryEntry{Class: "capable", Display: "Capable", ContextWindow: 1000000},
		registryEntry{Class: "removed", disabledReason: classRemovedReason},
		registryEntry{Class: "hidden", pickerHidden: true},
		registryEntry{Class: "images", Modality: modalityImage},
		registryEntry{Class: "tasks", Modality: modalityTask},
		registryEntry{Class: "messages-only"},
	)
	lan.pref.mu.Lock()
	old := lan.pref.classes
	lan.pref.classes = map[string]classPref{
		"messages-only": {Members: []classMemberPref{{Kind: kindAnthropic}, {Kind: kindHarness}}},
	}
	lan.pref.mu.Unlock()
	t.Cleanup(func() {
		lan.pref.mu.Lock()
		lan.pref.classes = old
		lan.pref.mu.Unlock()
	})

	w := httptest.NewRecorder()
	agyModelsHandlerFor(w, httptest.NewRequest(http.MethodGet, hpAgyModelsPath, nil), lan)
	type model struct {
		ID      string `json:"id"`
		Display string `json:"display_name"`
		Window  int    `json:"context_length"`
	}
	var got struct {
		Data []model `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := []model{{"capable", "Capable", 1000000}, {"custom", "Custom", 65536}}
	if w.Code != http.StatusOK || !reflect.DeepEqual(got.Data, want) {
		t.Fatalf("GET %s = %d %s, want %v", hpAgyModelsPath, w.Code, w.Body, want)
	}
}
