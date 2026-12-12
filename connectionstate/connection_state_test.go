// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package connectionstate

import (
	"testing"

	"cloud.google.com/go/spanner"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func noop(v string) (string, error) {
	return v, nil
}

func TestSetValueOutsideTransaction(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		for _, setToValue := range []string{"new-value", ""} {
			state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
			if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
				t.Fatalf("initial value mismatch\n Got: %v\nWant: %v", g, w)
			}
			if err := prop.SetValue(state, setToValue, ContextUser); err != nil {
				t.Fatal(err)
			}
			if g, w := prop.GetValueOrDefault(state), setToValue; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
		}
	}
}

func TestSetValueInTransactionAndCommit(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		for _, setToValue := range []string{"new-value", ""} {
			state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
			if err := state.Begin(); err != nil {
				t.Fatal(err)
			}
			if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
				t.Fatalf("initial value mismatch\n Got: %v\nWant: %v", g, w)
			}
			if err := prop.SetValue(state, setToValue, ContextUser); err != nil {
				t.Fatal(err)
			}
			if g, w := prop.GetValueOrDefault(state), setToValue; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}

			// Verify that the change is persisted if the transaction is committed.
			if err := state.Commit(); err != nil {
				t.Fatal(err)
			}
			if g, w := prop.GetValueOrDefault(state), setToValue; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
		}
	}
}

func TestSetValueInTransactionAndRollback(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		for _, setToValue := range []string{"new-value", ""} {
			state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
			if err := state.Begin(); err != nil {
				t.Fatal(err)
			}
			if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
				t.Fatalf("initial value mismatch\n Got: %v\nWant: %v", g, w)
			}
			if err := prop.SetValue(state, setToValue, ContextUser); err != nil {
				t.Fatal(err)
			}
			if g, w := prop.GetValueOrDefault(state), setToValue; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}

			// Verify that the change is rolled back if the transaction is rolled back and the connection
			// state is transactional.
			if err := state.Rollback(); err != nil {
				t.Fatal(err)
			}
			var expected string
			if tp == TypeTransactional {
				expected = prop.defaultValue
			} else {
				expected = setToValue
			}
			if g, w := prop.GetValueOrDefault(state), expected; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
		}
	}
}

func TestResetValueOutsideTransaction(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		_ = prop.SetValue(state, "new-value", ContextUser)
		if err := prop.ResetValue(state, ContextUser); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestResetValueInTransactionAndCommit(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		if err := state.Begin(); err != nil {
			t.Fatal(err)
		}

		// Change the value to something else than the default and commit.
		_ = prop.SetValue(state, "new-value", ContextUser)
		_ = state.Commit()
		if g, w := prop.GetValueOrDefault(state), "new-value"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}

		// Now reset the value to the default in a new transaction.
		if err := state.Begin(); err != nil {
			t.Fatal(err)
		}
		if err := prop.ResetValue(state, ContextUser); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}

		// Verify that the change is persisted if the transaction is committed.
		if err := state.Commit(); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestResetValueInTransactionAndRollback(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		if err := state.Begin(); err != nil {
			t.Fatal(err)
		}

		// Change the value to something else than the default and commit.
		_ = prop.SetValue(state, "new-value", ContextUser)
		if err := state.Commit(); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), "new-value"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}

		// Now reset the value to the default in a new transaction.
		if err := state.Begin(); err != nil {
			t.Fatal(err)
		}
		if err := prop.ResetValue(state, ContextUser); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}

		// Verify that the change is rolled back if the transaction is rolled back and the connection
		// state is transactional.
		if err := state.Rollback(); err != nil {
			t.Fatal(err)
		}
		// The value should be rolled back to "new-value" if the state is transactional.
		// The value should be "initial-value" if the state is non-transactional, as the Reset is persisted regardless
		// whether the transaction committed or not.
		var expected string
		if tp == TypeTransactional {
			expected = "new-value"
		} else {
			expected = prop.defaultValue
		}
		if g, w := prop.GetValueOrDefault(state), expected; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestSetLocalValue(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		if err := state.Begin(); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("initial value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if err := prop.SetLocalValue(state, "new-value"); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), "new-value"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}

		// Verify that the change is no longer visible once the transaction has ended, even if the
		// transaction was committed.
		if err := state.Commit(); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestSetStatementValue(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("initial value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if err := prop.SetStatementScopedValue(state, "new-value"); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), "new-value"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}

		// Verify that the change is no longer visible after the statement values have been cleared.
		state.ClearStatementScopedValues()
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestGetSessionValueOrDefault(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{prop.key: prop}
	if g, w := prop.GetSessionValueOrDefault(nil), "initial-value"; g != w {
		t.Fatalf("value mismatch for nil state\n Got: %v\nWant: %v", g, w)
	}
	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		if g, w := prop.GetSessionValueOrDefault(state), "initial-value"; g != w {
			t.Fatalf("initial value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if err := prop.SetValue(state, "session-value", ContextUser); err != nil {
			t.Fatal(err)
		}
		_ = state.Begin()
		// Values for the current transaction or statement do not change the session value.
		if err := prop.SetLocalValue(state, "local-value"); err != nil {
			t.Fatal(err)
		}
		if err := prop.SetStatementScopedValue(state, "statement-value"); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), "statement-value"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := prop.GetSessionValueOrDefault(state), "session-value"; g != w {
			t.Fatalf("session value mismatch\n Got: %v\nWant: %v", g, w)
		}
		// A session value that is set during a transaction is visible in that transaction.
		if err := prop.SetValue(state, "new-session-value", ContextUser); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetSessionValueOrDefault(state), "new-session-value"; g != w {
			t.Fatalf("session value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestSetLocalValueOutsideTransaction(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		// Setting a local value outside a transaction is a no-op.
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("initial value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if err := prop.SetLocalValue(state, "new-value"); err != nil {
			t.Fatal(err)
		}
		if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestSetLocalValueForStartupProperty(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextStartup, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		err := prop.SetLocalValue(state, "new-value")
		if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestSetInTransactionForStartupProperty(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextStartup, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		_ = state.Begin()
		err := prop.SetValue(state, "new-value", ContextUser)
		if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestSetStartupProperty(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextStartup, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		err := prop.SetValue(state, "new-value", ContextUser)
		if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestSetNormalAndLocalValue(t *testing.T) {
	prop := CreateConnectionProperty("my_property", "Test property", "initial-value", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"my_property": prop,
	}

	for _, commit := range []bool{true, false} {
		for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
			state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
			_ = state.Begin()
			if g, w := prop.GetValueOrDefault(state), prop.defaultValue; g != w {
				t.Fatalf("initial value mismatch\n Got: %v\nWant: %v", g, w)
			}
			// First set a local value.
			if err := prop.SetLocalValue(state, "local-value"); err != nil {
				t.Fatal(err)
			}
			if g, w := prop.GetValueOrDefault(state), "local-value"; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			// Then set a 'standard' value in a transaction.
			// This should override the local value.
			if err := prop.SetValue(state, "new-value", ContextUser); err != nil {
				t.Fatal(err)
			}
			if g, w := prop.GetValueOrDefault(state), "new-value"; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			// Then set yet another local value. This should take precedence within the current transaction.
			if err := prop.SetLocalValue(state, "second-local-value"); err != nil {
				t.Fatal(err)
			}
			if g, w := prop.GetValueOrDefault(state), "second-local-value"; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}

			// Verify that the last local value is lost when the transaction ends.
			// The value that was set in the transaction should be persisted if
			// the transaction is committed, or if we are using non-transactional state.
			if commit {
				_ = state.Commit()
				if g, w := prop.GetValueOrDefault(state), "new-value"; g != w {
					t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
				}
			} else {
				_ = state.Rollback()
				if tp == TypeNonTransactional {
					// The transaction was rolled back, but this should have no impact on the
					// SET statement in the transaction. So the new-value should be persisted.
					if g, w := prop.GetValueOrDefault(state), "new-value"; g != w {
						t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
					}
				} else {
					// The transaction was rolled back. The value should have been reset to
					// the value it had before the transaction.
					if g, w := prop.GetValueOrDefault(state), "initial-value"; g != w {
						t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
					}
				}
			}
		}
	}
}

func TestSetUnknownProperty(t *testing.T) {
	properties := map[string]ConnectionProperty{}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		// Try to add a new property without an extension to the connection state.
		// This should fail.
		prop := CreateConnectionProperty("prop", "Test property", "initial-value", false, nil, ContextUser, noop)
		err := prop.SetValue(state, "new-value", ContextUser)
		if g, w := spanner.ErrCode(err), codes.InvalidArgument; g != w {
			t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
		}

		// Adding a new property with an extension to the connection state should work.
		propWithExtension := CreateConnectionPropertyWithExtension("spanner", "prop3", "Test property 3", "initial-value-3", false, nil, ContextUser, noop)
		if err := propWithExtension.SetValue(state, "new-value", ContextUser); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReset(t *testing.T) {
	prop1 := CreateConnectionProperty("prop1", "Test property 1", "initial-value-1", false, nil, ContextUser, noop)
	prop2 := CreateConnectionProperty("prop2", "Test property 2", "initial-value-2", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		prop1.key: prop1,
		prop2.key: prop2,
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, map[string]ConnectionPropertyValue{})
		_ = prop1.SetValue(state, "new-value-1", ContextUser)
		_ = prop2.SetValue(state, "new-value-2", ContextUser)
		// Add a new property to the connection state. This will be removed when the state is reset.
		prop3 := CreateConnectionPropertyWithExtension("spanner", "prop3", "Test property 3", "initial-value-3", false, nil, ContextUser, noop)
		if err := prop3.SetValue(state, "new-value-3", ContextUser); err != nil {
			t.Fatal(err)
		}

		if g, w := prop1.GetValueOrDefault(state), "new-value-1"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := prop2.GetValueOrDefault(state), "new-value-2"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := prop3.GetValueOrDefault(state), "new-value-3"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}

		if err := state.Reset(ContextUser); err != nil {
			t.Fatal(err)
		}
	}
}

func TestResetWithInitialValues(t *testing.T) {
	prop1 := CreateConnectionProperty("prop1", "Test property 1", "default-value-1", false, nil, ContextUser, noop)
	prop2 := CreateConnectionProperty("prop2", "Test property 2", "default-value-2", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		prop1.key: prop1,
		prop2.key: prop2,
	}
	initialValues := map[string]ConnectionPropertyValue{
		prop2.key: prop2.CreateTypedInitialValue("initial-value-2"),
	}

	for _, tp := range []Type{TypeTransactional, TypeNonTransactional} {
		state, _ := NewConnectionState(tp, properties, initialValues)
		// Verify that prop1 has the default value of the property, and that prop2 has the initial value that was
		// passed in when the ConnectionState was created.
		if g, w := prop1.GetValueOrDefault(state), "default-value-1"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := prop2.GetValueOrDefault(state), "initial-value-2"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}

		// Verify that updating the values works.
		_ = prop1.SetValue(state, "new-value-1", ContextUser)
		_ = prop2.SetValue(state, "new-value-2", ContextUser)

		if g, w := prop1.GetValueOrDefault(state), "new-value-1"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := prop2.GetValueOrDefault(state), "new-value-2"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}

		// Resetting the values should bring them back to the original values.
		if err := state.Reset(ContextUser); err != nil {
			t.Fatal(err)
		}
		if g, w := prop1.GetValueOrDefault(state), "default-value-1"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := prop2.GetValueOrDefault(state), "initial-value-2"; g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestConnectionState_Aliases(t *testing.T) {
	t.Parallel()

	properties := map[string]ConnectionProperty{
		"target_prop": &TypedConnectionProperty[string]{
			key:             "target_prop",
			name:            "target_prop",
			defaultValue:    "default-val",
			hasDefaultValue: true,
			context:         ContextUser,
			converter:       ConvertString,
		},
	}

	state, _ := NewConnectionState(TypeNonTransactional, properties, map[string]ConnectionPropertyValue{})
	state.AddAlias("alias_rw", "target_prop", false)
	state.AddAlias("alias_ro", "target_prop", true)

	// 1. Get through alias
	val, ok, err := state.GetValue("", "alias_rw")
	if err != nil {
		t.Fatal(err)
	}
	if !ok || val != "default-val" {
		t.Errorf("GetValue got %v, %t, want 'default-val', true", val, ok)
	}

	// 2. Set through read-write alias
	if err := state.SetValue("", "alias_rw", "new-val", ContextUser); err != nil {
		t.Fatal(err)
	}
	val, _, _ = state.GetValue("", "target_prop")
	if val != "new-val" {
		t.Errorf("expected target_prop to be updated to 'new-val', got %v", val)
	}

	// 3. Set through read-only alias should fail
	if err := state.SetValue("", "alias_ro", "other-val", ContextUser); err == nil {
		t.Error("expected error when setting read-only alias, got nil")
	}

	// 4. Get through read-only alias should still work and reflect the updated target value
	val, _, _ = state.GetValue("", "alias_ro")
	if val != "new-val" {
		t.Errorf("expected GetValue through read-only alias to return 'new-val', got %v", val)
	}
}

func TestPGTransactionState(t *testing.T) {
	t.Run("DefaultIdleState", func(t *testing.T) {
		state, err := NewConnectionState(TypeTransactional, nil, nil)
		if err != nil {
			t.Fatalf("unexpected error creating state: %v", err)
		}
		if g, w := state.TransactionState(), TransactionStateIdle; g != w {
			t.Errorf("default transaction state mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("BeginAndCommitTransitions", func(t *testing.T) {
		state, _ := NewConnectionState(TypeTransactional, nil, nil)
		if err := state.Begin(); err != nil {
			t.Fatalf("Begin failed: %v", err)
		}
		if g, w := state.TransactionState(), TransactionStateTransaction; g != w {
			t.Errorf("state after Begin mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if err := state.Commit(); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
		if g, w := state.TransactionState(), TransactionStateIdle; g != w {
			t.Errorf("state after Commit mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("SetTransactionFailedAndRollback", func(t *testing.T) {
		state, _ := NewConnectionState(TypeTransactional, nil, nil)
		_ = state.Begin()
		state.SetTransactionFailed()
		if g, w := state.TransactionState(), TransactionStateFailed; g != w {
			t.Errorf("state after SetTransactionFailed mismatch\nGot:  %v\nWant: %v", g, w)
		}
		_ = state.Rollback()
		if g, w := state.TransactionState(), TransactionStateIdle; g != w {
			t.Errorf("state after Rollback mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("SetTransactionActive", func(t *testing.T) {
		state, _ := NewConnectionState(TypeTransactional, nil, nil)
		if err := state.Begin(); err != nil {
			t.Fatalf("Begin failed: %v", err)
		}
		if g, w := state.TransactionState(), TransactionStateTransaction; g != w {
			t.Errorf("state after Begin mismatch\nGot:  %v\nWant: %v", g, w)
		}
		state.SetTransactionFailed()
		if g, w := state.TransactionState(), TransactionStateFailed; g != w {
			t.Errorf("state after SetTransactionFailed mismatch\nGot:  %v\nWant: %v", g, w)
		}
		state.SetTransactionActive()
		if g, w := state.TransactionState(), TransactionStateTransaction; g != w {
			t.Errorf("state after SetTransactionActive mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if err := state.Commit(); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
		if g, w := state.TransactionState(), TransactionStateIdle; g != w {
			t.Errorf("state after Commit mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("SetTransactionActiveOutsideTransaction", func(t *testing.T) {
		state, _ := NewConnectionState(TypeTransactional, nil, nil)
		state.SetTransactionActive()
		if g, w := state.TransactionState(), TransactionStateIdle; g != w {
			t.Errorf("state after SetTransactionActive outside transaction mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("CheckInErrorTxState_EnforceInErrorState", func(t *testing.T) {
		state, _ := NewConnectionState(TypeTransactional, nil, nil)
		state.SetInErrorTxBehavior(InErrorTxBehaviorEnforceInErrorState)
		_ = state.Begin()
		state.SetTransactionFailed()

		if err := state.CheckInErrorTxState(false); err == nil {
			t.Errorf("expected error when CheckInErrorTxState(false) in state E")
		} else if g, w := status.Code(err), codes.FailedPrecondition; g != w {
			t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
		}

		if err := state.CheckInErrorTxState(true); err != nil {
			t.Errorf("expected nil error for COMMIT/ROLLBACK in state E, got %v", err)
		}
	})

	t.Run("CheckInErrorTxState_SetTransactionActive", func(t *testing.T) {
		state, _ := NewConnectionState(TypeTransactional, nil, nil)
		state.SetInErrorTxBehavior(InErrorTxBehaviorEnforceInErrorState)
		if err := state.Begin(); err != nil {
			t.Fatalf("Begin failed: %v", err)
		}
		state.SetTransactionFailed()

		if err := state.CheckInErrorTxState(false); err == nil {
			t.Errorf("expected error when CheckInErrorTxState(false) in state E")
		} else if g, w := status.Code(err), codes.FailedPrecondition; g != w {
			t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
		}

		state.SetTransactionActive()

		if err := state.CheckInErrorTxState(false); err != nil {
			t.Errorf("expected nil error when CheckInErrorTxState(false) in state T, got %v", err)
		}
	})

	t.Run("SetTransactionActive_Idempotent", func(t *testing.T) {
		state, _ := NewConnectionState(TypeTransactional, nil, nil)
		if err := state.Begin(); err != nil {
			t.Fatalf("Begin failed: %v", err)
		}
		state.SetTransactionActive()
		if g, w := state.TransactionState(), TransactionStateTransaction; g != w {
			t.Errorf("state after idempotent SetTransactionActive mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("SetTransactionActive_PostRollback", func(t *testing.T) {
		state, _ := NewConnectionState(TypeTransactional, nil, nil)
		if err := state.Begin(); err != nil {
			t.Fatalf("Begin failed: %v", err)
		}
		if err := state.Rollback(); err != nil {
			t.Fatalf("Rollback failed: %v", err)
		}
		state.SetTransactionActive()
		if g, w := state.TransactionState(), TransactionStateIdle; g != w {
			t.Errorf("state after SetTransactionActive post-rollback mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("SetTransactionActive_PostCommit", func(t *testing.T) {
		state, _ := NewConnectionState(TypeTransactional, nil, nil)
		if err := state.Begin(); err != nil {
			t.Fatalf("Begin failed: %v", err)
		}
		if err := state.Commit(); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
		state.SetTransactionActive()
		if g, w := state.TransactionState(), TransactionStateIdle; g != w {
			t.Errorf("state after SetTransactionActive post-commit mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})
}

func setupSensitivePropertiesTestState(t *testing.T) *ConnectionState {
	secretProp := CreateSensitiveConnectionProperty("secret_key", "Secret property", "initial_secret", true, nil, ContextStartup, noop)
	secretUserProp := CreateSensitiveConnectionProperty("secret_user_key", "Secret user property", "initial_user_secret", true, nil, ContextUser, noop)
	normalProp := CreateConnectionProperty("normal_key", "Normal property", "initial_normal", true, nil, ContextUser, noop)
	secretExtProp := CreateSensitiveConnectionPropertyWithExtension("custom", "sensitive_ext", "Custom extension secret", "initial_ext", true, nil, ContextStartup, noop)

	properties := map[string]ConnectionProperty{
		secretProp.Key():     secretProp,
		secretUserProp.Key(): secretUserProp,
		normalProp.Key():     normalProp,
		secretExtProp.Key():  secretExtProp,
	}

	state, err := NewConnectionState(TypeNonTransactional, properties, map[string]ConnectionPropertyValue{})
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}
	state.AddAlias("secret_alias", "secret_key", false /* readOnly */)
	state.AddAlias("secret_alias_ro", "secret_key", true /* readOnly */)
	return state
}

func TestConnectionState_FindProperty_Sensitive(t *testing.T) {
	state := setupSensitivePropertiesTestState(t)

	findTests := []struct {
		name          string
		extension     string
		propName      string
		wantSensitive bool
		wantCode      codes.Code
	}{
		{
			name:          "sensitive property is marked sensitive",
			extension:     "",
			propName:      "secret_key",
			wantSensitive: true,
			wantCode:      codes.OK,
		},
		{
			name:          "sensitive property case insensitive",
			extension:     "",
			propName:      "SECRET_KEY",
			wantSensitive: true,
			wantCode:      codes.OK,
		},
		{
			name:          "alias to sensitive property resolves and is sensitive",
			extension:     "",
			propName:      "secret_alias",
			wantSensitive: true,
			wantCode:      codes.OK,
		},
		{
			name:          "read-only alias to sensitive property resolves and is sensitive",
			extension:     "",
			propName:      "secret_alias_ro",
			wantSensitive: true,
			wantCode:      codes.OK,
		},
		{
			name:          "sensitive extension property is marked sensitive",
			extension:     "custom",
			propName:      "sensitive_ext",
			wantSensitive: true,
			wantCode:      codes.OK,
		},
		{
			name:          "normal property is not sensitive",
			extension:     "",
			propName:      "normal_key",
			wantSensitive: false,
			wantCode:      codes.OK,
		},
		{
			name:          "unknown property returns InvalidArgument",
			extension:     "",
			propName:      "unknown_prop",
			wantSensitive: false,
			wantCode:      codes.InvalidArgument,
		},
	}

	for _, tc := range findTests {
		t.Run(tc.name, func(t *testing.T) {
			prop, err := state.FindProperty(tc.extension, tc.propName)
			if g, w := status.Code(err), tc.wantCode; g != w {
				t.Fatalf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if tc.wantCode == codes.OK {
				if g, w := prop.IsSensitive(), tc.wantSensitive; g != w {
					t.Errorf("IsSensitive mismatch\nGot:  %v\nWant: %v", g, w)
				}
			}
		})
	}
}

func TestConnectionState_GetValue_Sensitive(t *testing.T) {
	state := setupSensitivePropertiesTestState(t)

	getValueTests := []struct {
		name      string
		extension string
		propName  string
		wantCode  codes.Code
		wantVal   any
	}{
		{
			name:      "sensitive property returns value for programmatic access",
			extension: "",
			propName:  "secret_key",
			wantCode:  codes.OK,
			wantVal:   "initial_secret",
		},
		{
			name:      "sensitive property case insensitive returns value",
			extension: "",
			propName:  "SECRET_KEY",
			wantCode:  codes.OK,
			wantVal:   "initial_secret",
		},
		{
			name:      "alias to sensitive property returns value",
			extension: "",
			propName:  "secret_alias",
			wantCode:  codes.OK,
			wantVal:   "initial_secret",
		},
		{
			name:      "sensitive extension property returns value",
			extension: "custom",
			propName:  "sensitive_ext",
			wantCode:  codes.OK,
			wantVal:   "initial_ext",
		},
		{
			name:      "normal property returns value",
			extension: "",
			propName:  "normal_key",
			wantCode:  codes.OK,
			wantVal:   "initial_normal",
		},
		{
			name:      "unknown property returns InvalidArgument",
			extension: "",
			propName:  "unknown_prop",
			wantCode:  codes.InvalidArgument,
		},
	}

	for _, tc := range getValueTests {
		t.Run(tc.name, func(t *testing.T) {
			val, _, err := state.GetValue(tc.extension, tc.propName)
			if g, w := status.Code(err), tc.wantCode; g != w {
				t.Fatalf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if tc.wantCode == codes.OK {
				if g, w := val, tc.wantVal; g != w {
					t.Errorf("value mismatch\nGot:  %v\nWant: %v", g, w)
				}
			}
		})
	}
}

func TestConnectionState_SetValue_Sensitive(t *testing.T) {
	setValueTests := []struct {
		name      string
		operation func(state *ConnectionState) error
		wantCode  codes.Code
	}{
		{
			name: "sensitive property SetValue in ContextStartup succeeds",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "secret_key", "new_secret", ContextStartup)
			},
			wantCode: codes.OK,
		},
		{
			name: "sensitive property SetValue in ContextUser fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "secret_key", "new_secret", ContextUser)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "sensitive property SetValue NULL in ContextUser fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "secret_key", "null", ContextUser)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "sensitive property SetValue DEFAULT in ContextUser fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "secret_key", "default", ContextUser)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "sensitive property SetLocalValue fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetLocalValue("", "secret_key", "new_secret", false)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "sensitive property SetStatementScopedValue fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetStatementScopedValue("", "secret_key", "new_secret")
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "alias to sensitive property SetValue fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "secret_alias", "new_secret", ContextUser)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "read-only alias to sensitive property SetValue fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "secret_alias_ro", "new_secret", ContextUser)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "sensitive extension property SetValue fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetValue("custom", "sensitive_ext", "new_secret", ContextUser)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "ContextUser sensitive property SetValue in ContextUser fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "secret_user_key", "new_secret", ContextUser)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "ContextUser sensitive property SetValue NULL fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "secret_user_key", "null", ContextUser)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "ContextUser sensitive property SetValue DEFAULT fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "secret_user_key", "default", ContextUser)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "ContextUser sensitive property SetLocalValue fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetLocalValue("", "secret_user_key", "new_secret", false)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "ContextUser sensitive property SetStatementScopedValue fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				return state.SetStatementScopedValue("", "secret_user_key", "new_secret")
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "sensitive property SET TRANSACTION outside transaction fails with FailedPrecondition",
			operation: func(state *ConnectionState) error {
				return state.SetLocalValue("", "secret_user_key", "new_secret", true)
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "sensitive property SET TRANSACTION inside transaction fails with PermissionDenied",
			operation: func(state *ConnectionState) error {
				if err := state.Begin(); err != nil {
					return err
				}
				return state.SetLocalValue("", "secret_user_key", "new_secret", true)
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "normal property SetValue succeeds",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "normal_key", "new_normal", ContextUser)
			},
			wantCode: codes.OK,
		},
		{
			name: "unknown property SetValue returns InvalidArgument",
			operation: func(state *ConnectionState) error {
				return state.SetValue("", "unknown_prop", "val", ContextUser)
			},
			wantCode: codes.InvalidArgument,
		},
	}

	for _, tc := range setValueTests {
		t.Run(tc.name, func(t *testing.T) {
			state := setupSensitivePropertiesTestState(t)
			err := tc.operation(state)
			if g, w := status.Code(err), tc.wantCode; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConnectionState_ExtractValues_Sensitive(t *testing.T) {
	secretProp := CreateSensitiveConnectionProperty("secret_key", "Secret property", "", false, nil, ContextStartup, noop)
	properties := map[string]ConnectionProperty{
		secretProp.Key(): secretProp,
	}

	tests := []struct {
		name      string
		rawValues map[string]string
		wantVal   string
	}{
		{
			name:      "exact key name",
			rawValues: map[string]string{"secret_key": "secret-val-1"},
			wantVal:   "secret-val-1",
		},
		{
			name:      "underscore stripped key name",
			rawValues: map[string]string{"secretkey": "secret-val-2"},
			wantVal:   "secret-val-2",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			extracted, err := ExtractValues(properties, tc.rawValues)
			if err != nil {
				t.Fatalf("ExtractValues failed: %v", err)
			}
			val, ok := extracted[secretProp.Key()]
			if g, w := ok, true; g != w {
				t.Fatalf("extracted map key presence mismatch\nGot:  %v\nWant: %v", g, w)
			}
			gotVal, err := val.GetValue()
			if err != nil {
				t.Fatalf("val.GetValue() failed: %v", err)
			}
			if g, w := gotVal, tc.wantVal; g != w {
				t.Errorf("extracted value mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConnectionState_Reset_SensitiveScrubbed(t *testing.T) {
	secretProp := CreateSensitiveConnectionProperty("secret_key", "Secret property", "", false, nil, ContextStartup, noop)
	normalProp := CreateConnectionProperty("normal_key", "Normal property", "default_normal", true, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		secretProp.Key(): secretProp,
		normalProp.Key(): normalProp,
	}

	// Simulate scrubbed initialPropertyValues where the sensitive property was deleted.
	state, err := NewConnectionState(TypeTransactional, properties, map[string]ConnectionPropertyValue{})
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	if err := state.SetValue("", "normal_key", "changed", ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}
	if err := state.Reset(ContextStartup); err != nil {
		t.Fatalf("Reset(ContextStartup) failed: %v", err)
	}

	val, hasValue, err := state.GetValue("", "secret_key")
	if err != nil {
		t.Fatalf("GetValue(secret_key) failed: %v", err)
	}
	if g, w := hasValue, false; g != w {
		t.Errorf("secret_key hasValue after Reset mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := val, ""; g != w {
		t.Errorf("secret_key value after Reset mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func mustCreateInternalConnectionProperty[T comparable](t *testing.T, name string, defaultValue T) *TypedConnectionProperty[T] {
	t.Helper()
	prop, err := CreateInternalConnectionProperty(name, defaultValue)
	if err != nil {
		t.Fatalf("failed to create internal property %q: %v", name, err)
	}
	return prop
}

func mustCreateInternalConnectionPropertyWithContext[T comparable](t *testing.T, name string, defaultValue T, context Context) *TypedConnectionProperty[T] {
	t.Helper()
	prop, err := CreateInternalConnectionPropertyWithContext(name, defaultValue, context)
	if err != nil {
		t.Fatalf("failed to create internal property %q: %v", name, err)
	}
	return prop
}

func TestInternalConnectionProperty_PrimitiveType(t *testing.T) {
	prop, err := CreateInternalConnectionProperty("internal_int", 42)
	if err != nil {
		t.Fatalf("CreateInternalConnectionProperty failed: %v", err)
	}
	if g, w := prop.Internal(), true; g != w {
		t.Errorf("Internal() mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := prop.Context(), Context(ContextUser); g != w {
		t.Errorf("Context() mismatch\nGot:  %v\nWant: %v", g, w)
	}

	state, err := NewConnectionState(TypeNonTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	// Initial value should be defaultValue.
	if g, w := prop.GetValueOrDefault(state), 42; g != w {
		t.Errorf("initial value mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Set statement-scoped value.
	if err := prop.SetStatementScopedValue(state, 100); err != nil {
		t.Fatalf("SetStatementScopedValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), 100; g != w {
		t.Errorf("statement-scoped value mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Clear statement-scoped value.
	state.ClearStatementScopedValues()
	if g, w := prop.GetValueOrDefault(state), 42; g != w {
		t.Errorf("value after clear mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Set connection-level value.
	if err := prop.SetValue(state, 200, ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), 200; g != w {
		t.Errorf("connection value mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Reset state should clear/reset the value back to default.
	if err := state.Reset(ContextUser); err != nil {
		t.Fatalf("Reset failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), 42; g != w {
		t.Errorf("value after Reset mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_PointerType(t *testing.T) {
	type customData struct {
		names []string
		tags  map[string]string
	}

	defaultData := &customData{names: []string{"default"}}
	prop := mustCreateInternalConnectionProperty(t, "internal_ptr", defaultData)

	state, err := NewConnectionState(TypeNonTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	if g, w := len(prop.GetValueOrDefault(state).names), 1; g != w {
		t.Errorf("default names length mismatch\nGot:  %v\nWant: %v", g, w)
	}

	scopedData := &customData{
		names: []string{"alice", "bob"},
		tags:  map[string]string{"env": "test"},
	}
	if err := prop.SetStatementScopedValue(state, scopedData); err != nil {
		t.Fatalf("SetStatementScopedValue failed: %v", err)
	}

	val := prop.GetValueOrDefault(state)
	if g, w := len(val.names), 2; g != w {
		t.Errorf("statement-scoped names length mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := val.tags["env"], "test"; g != w {
		t.Errorf("statement-scoped tag mismatch\nGot:  %v\nWant: %v", g, w)
	}

	state.ClearStatementScopedValues()
	if g, w := len(prop.GetValueOrDefault(state).names), 1; g != w {
		t.Errorf("names length after clear mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_InvisibilityToStringAPIs(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "internal_hidden", "secret")
	properties := map[string]ConnectionProperty{
		prop.Key(): prop,
	}

	state, err := NewConnectionState(TypeTransactional, properties, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	// 1. GetValue should fail.
	if _, _, err := state.GetValue("", "internal_hidden"); err == nil {
		t.Errorf("expected error from GetValue for internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// 2. SetValue should fail.
	if err := state.SetValue("", "internal_hidden", "new_secret", ContextUser); err == nil {
		t.Errorf("expected error from SetValue for internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// 3. SetLocalValue should fail.
	if err := state.SetLocalValue("", "internal_hidden", "new_secret", false); err == nil {
		t.Errorf("expected error from SetLocalValue for internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// 4. SetStatementScopedValue should fail.
	if err := state.SetStatementScopedValue("", "internal_hidden", "new_secret"); err == nil {
		t.Errorf("expected error from SetStatementScopedValue for internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// 5. Invisibility after setting statement-scoped value programmatically.
	if err := prop.SetStatementScopedValue(state, "active_secret"); err != nil {
		t.Fatalf("SetStatementScopedValue failed: %v", err)
	}
	if _, _, err := state.GetValue("", "internal_hidden"); err == nil {
		t.Errorf("expected error from GetValue for internal property with active statement scope, got nil")
	}
}

func TestInternalConnectionProperty_TransactionalBehavior(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "internal_tx", "initial")
	state, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	if err := state.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if err := prop.SetValue(state, "in_tx", ContextUser); err != nil {
		t.Fatalf("SetValue in tx failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "in_tx"; g != w {
		t.Errorf("value in tx mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := state.Rollback(); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "initial"; g != w {
		t.Errorf("value after rollback mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_DotInNameReturnsError(t *testing.T) {
	prop, err := CreateInternalConnectionProperty("spanner.internal_tag", "secret")
	if err == nil {
		t.Errorf("expected error from CreateInternalConnectionProperty for name with '.', got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if prop != nil {
		t.Errorf("expected nil property on error\nGot:  %v\nWant: <nil>", prop)
	}
}

func TestInternalConnectionProperty_EmptyNameReturnsError(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"empty", ""},
		{"spaces", "   "},
		{"whitespace", "\t\n"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			prop, err := CreateInternalConnectionProperty(tc.input, "secret")
			if err == nil {
				t.Errorf("expected error from CreateInternalConnectionProperty for name %q, got nil", tc.input)
			} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
				t.Errorf("error code mismatch for name %q\nGot:  %v\nWant: %v", tc.input, g, w)
			}
			if prop != nil {
				t.Errorf("expected nil property on error for name %q\nGot:  %v\nWant: <nil>", tc.input, prop)
			}
		})
	}
}

func TestInternalConnectionProperty_TrimsWhitespaceInName(t *testing.T) {
	prop, err := CreateInternalConnectionProperty("  internal_tag  ", "val")
	if err != nil {
		t.Fatalf("CreateInternalConnectionProperty failed: %v", err)
	}
	if g, w := prop.name, "internal_tag"; g != w {
		t.Errorf("name mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := prop.Key(), "internal_tag"; g != w {
		t.Errorf("Key() mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_ExtensionInvisibility(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "internal_tag", "secret")
	properties := map[string]ConnectionProperty{
		prop.Key(): prop,
	}

	state, err := NewConnectionState(TypeTransactional, properties, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	// Direct access via non-extension SQL returns error (internal property is invisible to SQL)
	if _, _, err := state.GetValue("", "internal_tag"); err == nil {
		t.Errorf("expected error from GetValue for internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := state.SetValue("", "internal_tag", "override", ContextUser); err == nil {
		t.Errorf("expected error from SetValue for internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// An extension property with the same name (e.g. spanner.internal_tag) is completely separate
	if err := state.SetValue("spanner", "internal_tag", "extension_val", ContextUser); err != nil {
		t.Fatalf("SetValue for extension property failed: %v", err)
	}
	val, ok, err := state.GetValue("spanner", "internal_tag")
	if err != nil {
		t.Fatalf("GetValue for extension failed: %v", err)
	}
	if g, w := ok, true; g != w {
		t.Errorf("extension ok mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := val, "extension_val"; g != w {
		t.Errorf("extension value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := prop.GetValueOrDefault(state), "secret"; g != w {
		t.Errorf("internal property corrupted by extension set\nGot:  %v\nWant: %v", g, w)
	}

	// Now test an unregistered internal property set only at statement scope.
	unregisteredState, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}
	if err := prop.SetStatementScopedValue(unregisteredState, "active_secret"); err != nil {
		t.Fatalf("SetStatementScopedValue failed: %v", err)
	}

	if _, _, err := unregisteredState.GetValue("", "internal_tag"); err == nil {
		t.Errorf("expected error from GetValue for unregistered statement-scoped internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := unregisteredState.SetValue("", "internal_tag", "hacked", ContextUser); err == nil {
		t.Errorf("expected error from SetValue for unregistered statement-scoped internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := prop.GetValueOrDefault(unregisteredState), "active_secret"; g != w {
		t.Errorf("statement-scoped secret value corrupted\nGot:  %v\nWant: %v", g, w)
	}

	// Also test local scope in isolation
	unregisteredState.ClearStatementScopedValues()
	if err := unregisteredState.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if err := prop.SetLocalValue(unregisteredState, "local_secret"); err != nil {
		t.Fatalf("SetLocalValue failed: %v", err)
	}
	if _, _, err := unregisteredState.GetValue("", "internal_tag"); err == nil {
		t.Errorf("expected error from GetValue for local internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Also test transaction scope in isolation
	unregisteredTxState, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}
	if err := unregisteredTxState.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if err := prop.SetValue(unregisteredTxState, "tx_secret", ContextUser); err != nil {
		t.Fatalf("SetValue in tx failed: %v", err)
	}
	if _, _, err := unregisteredTxState.GetValue("", "internal_tag"); err == nil {
		t.Errorf("expected error from GetValue for tx internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Test alias resolution for internal property in findProperty
	stateWithAlias, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{
		"target_prop": mustCreateInternalConnectionProperty(t, "target_prop", "val"),
	}, nil)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	stateWithAlias.AddAlias("alias_prop", "target_prop", false)
	if _, _, err := stateWithAlias.GetValue("", "alias_prop"); err == nil {
		t.Errorf("expected error from GetValue for alias to internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_ResetBehavior(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "internal_reset", "default_val")
	state, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	// Verify hasDefaultValue is true for default value.
	if g, w := prop.CreateDefaultValue().HasValue(), true; g != w {
		t.Errorf("HasValue on default mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// 1. Statement-scoped set and reset
	if err := prop.SetStatementScopedValue(state, "statement_custom"); err != nil {
		t.Fatalf("SetStatementScopedValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "statement_custom"; g != w {
		t.Errorf("value after statement set mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := prop.ResetStatementScopedValue(state); err != nil {
		t.Fatalf("ResetStatementScopedValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
		t.Errorf("value after statement reset mismatch\nGot:  %v\nWant: %v", g, w)
	}
	// Verify GetValueOrError succeeds after statement reset
	if val, hasVal, err := prop.GetValueOrError(state); err != nil {
		t.Fatalf("GetValueOrError after statement reset failed: %v", err)
	} else {
		if g, w := hasVal, true; g != w {
			t.Errorf("GetValueOrError hasVal mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := val, "default_val"; g != w {
			t.Errorf("GetValueOrError val mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}

	state.ClearStatementScopedValues()

	// 2. Session-level set and reset on unregistered internal property
	if err := prop.SetValue(state, "session_custom", ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "session_custom"; g != w {
		t.Errorf("value after session set mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := prop.ResetValue(state, ContextUser); err != nil {
		t.Fatalf("ResetValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
		t.Errorf("value after session reset mismatch\nGot:  %v\nWant: %v", g, w)
	}
	// Verify GetValueOrError succeeds after session reset (not marked as removed)
	if val, hasVal, err := prop.GetValueOrError(state); err != nil {
		t.Fatalf("GetValueOrError after session reset failed: %v", err)
	} else {
		if g, w := hasVal, true; g != w {
			t.Errorf("GetValueOrError hasVal mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := val, "default_val"; g != w {
			t.Errorf("GetValueOrError val mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}

	// 3. Verify setting a new value after reset clears removed flag and updates value
	if err := prop.SetValue(state, "after_reset", ContextUser); err != nil {
		t.Fatalf("SetValue after reset failed: %v", err)
	}
	if val, hasVal, err := prop.GetValueOrError(state); err != nil {
		t.Fatalf("GetValueOrError after set-after-reset failed: %v", err)
	} else {
		if g, w := hasVal, true; g != w {
			t.Errorf("GetValueOrError hasVal mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := val, "after_reset"; g != w {
			t.Errorf("GetValueOrError val mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}
}

func TestInternalConnectionProperty_ZeroValueDefaults(t *testing.T) {
	propBool := mustCreateInternalConnectionProperty(t, "enabled", false)
	propInt := mustCreateInternalConnectionProperty(t, "count", 0)
	propStr := mustCreateInternalConnectionProperty(t, "tag", "")

	properties := map[string]ConnectionProperty{
		propBool.Key(): propBool,
		propInt.Key():  propInt,
		propStr.Key():  propStr,
	}
	state, err := NewConnectionState(TypeTransactional, properties, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	if g, w := propBool.CreateDefaultValue().HasValue(), true; g != w {
		t.Errorf("propBool HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if val, ok, err := propBool.GetValue(state); err != nil {
		t.Fatalf("propBool GetValue failed: %v", err)
	} else {
		if g, w := ok, true; g != w {
			t.Errorf("propBool ok mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := val, false; g != w {
			t.Errorf("propBool val mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}

	if g, w := propInt.CreateDefaultValue().HasValue(), true; g != w {
		t.Errorf("propInt HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if val, ok, err := propInt.GetValue(state); err != nil {
		t.Fatalf("propInt GetValue failed: %v", err)
	} else {
		if g, w := ok, true; g != w {
			t.Errorf("propInt ok mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := val, 0; g != w {
			t.Errorf("propInt val mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}

	if g, w := propStr.CreateDefaultValue().HasValue(), true; g != w {
		t.Errorf("propStr HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if val, ok, err := propStr.GetValue(state); err != nil {
		t.Fatalf("propStr GetValue failed: %v", err)
	} else {
		if g, w := ok, true; g != w {
			t.Errorf("propStr ok mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := val, ""; g != w {
			t.Errorf("propStr val mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}
}

func TestInternalConnectionProperty_CaseNormalization(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "StatementContext", 123)
	if g, w := prop.Key(), "statementcontext"; g != w {
		t.Errorf("prop.Key() mismatch\nGot:  %v\nWant: %v", g, w)
	}

	state, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	if err := prop.SetStatementScopedValue(state, 456); err != nil {
		t.Fatalf("SetStatementScopedValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), 456; g != w {
		t.Errorf("GetValueOrDefault mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Invisibility via lowercase key
	if _, _, err := state.GetValue("", "statementcontext"); err == nil {
		t.Errorf("expected error from GetValue for internal property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_PreRegistered(t *testing.T) {
	prop := mustCreateInternalConnectionPropertyWithContext(t, "pre_reg", "default_val", ContextStartup)
	state, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{
		prop.Key(): prop,
	}, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
		t.Errorf("initial value mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := prop.SetValue(state, "startup_val", ContextStartup); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "startup_val"; g != w {
		t.Errorf("value after set mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Reset with ContextUser should not reset ContextStartup property
	if err := state.Reset(ContextUser); err != nil {
		t.Fatalf("Reset failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "startup_val"; g != w {
		t.Errorf("value after user reset mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Reset with ContextStartup should reset it back to default
	if err := state.Reset(ContextStartup); err != nil {
		t.Fatalf("Reset failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
		t.Errorf("value after startup reset mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_DefensiveNilChecks(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "nil_test", "default_val")

	if g, w := prop.GetValueOrDefault(nil), "default_val"; g != w {
		t.Errorf("GetValueOrDefault(nil) mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if _, _, err := prop.GetValueOrError(nil); err == nil {
		t.Errorf("expected error from GetValueOrError(nil), got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := prop.GetConnectionPropertyValue(nil), (ConnectionPropertyValue)(nil); g != w {
		t.Errorf("GetConnectionPropertyValue(nil) mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Setter and resetter nil checks
	tests := []struct {
		name string
		fn   func() error
	}{
		{"SetValue", func() error { return prop.SetValue(nil, "v", ContextUser) }},
		{"SetLocalValue", func() error { return prop.SetLocalValue(nil, "v") }},
		{"SetStatementScopedValue", func() error { return prop.SetStatementScopedValue(nil, "v") }},
		{"ResetValue", func() error { return prop.ResetValue(nil, ContextUser) }},
		{"ResetLocalValue", func() error { return prop.ResetLocalValue(nil) }},
		{"ResetStatementScopedValue", func() error { return prop.ResetStatementScopedValue(nil) }},
		{"SetDefaultValue", func() error { return prop.SetDefaultValue(nil, ContextUser) }},
		{"SetLocalDefaultValue", func() error { return prop.SetLocalDefaultValue(nil) }},
		{"SetStatementScopedDefaultValue", func() error { return prop.SetStatementScopedDefaultValue(nil) }},
		{"SetUntypedValue", func() error { return prop.SetUntypedValue(nil, "v", ContextUser) }},
		{"SetLocalUntypedValue", func() error { return prop.SetLocalUntypedValue(nil, "v") }},
		{"SetStatementScopedUntypedValue", func() error { return prop.SetStatementScopedUntypedValue(nil, "v") }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.fn()
			if err == nil {
				t.Errorf("expected error from %s on nil state, got nil", tc.name)
			} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}

	state, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
		t.Errorf("GetValueOrDefault on unregistered state mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if _, _, err := prop.GetValueOrError(state); err == nil {
		t.Errorf("expected error from GetValueOrError on unregistered property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := prop.GetConnectionPropertyValue(state), (ConnectionPropertyValue)(nil); g != w {
		t.Errorf("GetConnectionPropertyValue on unregistered state mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := prop.SetValue(state, "active_val", ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}
	if propVal := prop.GetConnectionPropertyValue(state); propVal == nil {
		t.Errorf("GetConnectionPropertyValue after set returned nil")
	} else if val, err := propVal.GetValue(); err != nil {
		t.Fatalf("propVal.GetValue failed: %v", err)
	} else if g, w := val, "active_val"; g != w {
		t.Errorf("GetConnectionPropertyValue value mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_CopyPreservesRemoved(t *testing.T) {
	prop := CreateConnectionProperty("ext_copy", "desc", "def", true, nil, ContextUser, ConvertString)
	state, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{
		prop.Key(): prop,
	}, nil)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	if err := prop.SetValue(state, "custom", ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}
	val := prop.GetConnectionPropertyValue(state)
	if val == nil {
		t.Fatalf("expected non-nil property value")
	}
	cp := val.Copy()
	if g, w := cp.isRemoved(), false; g != w {
		t.Errorf("isRemoved on initial copy mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if typedVal, ok := val.(*connectionPropertyValue[string]); ok {
		typedVal.removed = true
		cpRemoved := typedVal.Copy()
		if g, w := cpRemoved.isRemoved(), true; g != w {
			t.Errorf("isRemoved on removed copy mismatch\nGot:  %v\nWant: %v", g, w)
		}
	} else {
		t.Fatalf("unexpected type for val: %T", val)
	}

	// Verify that a removed property returns an error in GetValueOrError
	extState, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	extProp := &TypedConnectionProperty[string]{
		key:       "custom.dynamic_prop",
		extension: "custom",
		name:      "dynamic_prop",
		context:   ContextUser,
		converter: ConvertString,
	}
	if err := extProp.SetValue(extState, "custom_val", ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}
	// Reset on dynamic extension property sets removeAtReset: true and removed: true
	if err := extProp.ResetValue(extState, ContextUser); err != nil {
		t.Fatalf("ResetValue failed: %v", err)
	}
	if _, _, err := extProp.GetValueOrError(extState); err == nil {
		t.Errorf("expected error from GetValueOrError on removed property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Setting default value clears the removed flag
	if err := extProp.SetDefaultValue(extState, ContextUser); err != nil {
		t.Fatalf("SetDefaultValue failed: %v", err)
	}
	if val, hasVal, err := extProp.GetValueOrError(extState); err != nil {
		t.Fatalf("GetValueOrError after SetDefaultValue failed: %v", err)
	} else {
		if g, w := hasVal, false; g != w {
			t.Errorf("hasVal mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := val, ""; g != w {
			t.Errorf("val mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}
}

func TestInternalConnectionProperty_ConvertSafety(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "convert_test", "default_val")

	if _, err := prop.Convert("foo"); err == nil {
		t.Errorf("expected error from Convert on internal property without converter, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_LocalValueBehavior(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "internal_local", "initial")
	state, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	if err := state.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if err := prop.SetLocalValue(state, "local_val"); err != nil {
		t.Fatalf("SetLocalValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "local_val"; g != w {
		t.Errorf("local value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := state.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	// Local values are reset when the transaction completes.
	if g, w := prop.GetValueOrDefault(state), "initial"; g != w {
		t.Errorf("value after commit mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestInternalConnectionProperty_UntypedSetters(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "internal_untyped", "default_val")
	state, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	// Valid untyped session set
	if err := prop.SetUntypedValue(state, "untyped_session", ContextUser); err != nil {
		t.Fatalf("SetUntypedValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "untyped_session"; g != w {
		t.Errorf("untyped session value mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Invalid untyped session set
	if err := prop.SetUntypedValue(state, 12345, ContextUser); err == nil {
		t.Errorf("expected error from SetUntypedValue with wrong type, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Statement-scoped untyped
	if err := prop.SetStatementScopedUntypedValue(state, "untyped_statement"); err != nil {
		t.Fatalf("SetStatementScopedUntypedValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "untyped_statement"; g != w {
		t.Errorf("untyped statement value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := prop.SetStatementScopedUntypedValue(state, 12345); err == nil {
		t.Errorf("expected error from SetStatementScopedUntypedValue with wrong type, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Clear statement-scoped properties before checking local values
	state.ClearStatementScopedValues()

	// Local untyped
	if err := state.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if err := prop.SetLocalUntypedValue(state, "untyped_local"); err != nil {
		t.Fatalf("SetLocalUntypedValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "untyped_local"; g != w {
		t.Errorf("untyped local value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := prop.SetLocalUntypedValue(state, 12345); err == nil {
		t.Errorf("expected error from SetLocalUntypedValue with wrong type, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := state.Rollback(); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
}

func TestInternalConnectionProperty_DefaultSettersAndLocalReset(t *testing.T) {
	prop := mustCreateInternalConnectionProperty(t, "internal_defaults", "default_val")
	state, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	// Statement-scoped default
	if err := prop.SetStatementScopedValue(state, "statement_changed"); err != nil {
		t.Fatalf("SetStatementScopedValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "statement_changed"; g != w {
		t.Errorf("statement value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := prop.SetStatementScopedDefaultValue(state); err != nil {
		t.Fatalf("SetStatementScopedDefaultValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
		t.Errorf("value after SetStatementScopedDefaultValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	state.ClearStatementScopedValues()

	// Local default and reset
	if err := state.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if err := prop.SetLocalValue(state, "local_changed"); err != nil {
		t.Fatalf("SetLocalValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "local_changed"; g != w {
		t.Errorf("local value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := prop.ResetLocalValue(state); err != nil {
		t.Fatalf("ResetLocalValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
		t.Errorf("value after ResetLocalValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := prop.SetLocalValue(state, "local_changed_again"); err != nil {
		t.Fatalf("SetLocalValue failed: %v", err)
	}
	if err := prop.SetLocalDefaultValue(state); err != nil {
		t.Fatalf("SetLocalDefaultValue failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
		t.Errorf("value after SetLocalDefaultValue mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := state.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
}

func TestConnectionState_SetLocalValueOutsideTransactionError(t *testing.T) {
	state, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}
	if err := state.SetLocalValue("", "some_prop", "val", true); err == nil {
		t.Errorf("expected error from SetLocalValue with isSetTransaction outside tx, got nil")
	} else if g, w := status.Code(err), codes.FailedPrecondition; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConnectionState_DynamicExtensionAndUnknownProperties(t *testing.T) {
	state, err := NewConnectionState(TypeTransactional, nil, nil)
	if err != nil {
		t.Fatalf("failed to create connection state: %v", err)
	}

	// Unknown property without extension returns error
	if _, _, err := state.GetValue("", "nonexistent"); err == nil {
		t.Errorf("expected error from GetValue for unknown property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := state.SetValue("", "nonexistent", "val", ContextUser); err == nil {
		t.Errorf("expected error from SetValue for unknown property, got nil")
	} else if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Dynamic extension property can be set and read via StatementScoped and Session scopes
	if err := state.SetStatementScopedValue("custom", "scoped_prop", "scoped_val"); err != nil {
		t.Fatalf("SetStatementScopedValue failed: %v", err)
	}
	if val, ok, err := state.GetValue("custom", "scoped_prop"); err != nil {
		t.Fatalf("GetValue failed: %v", err)
	} else if !ok {
		t.Errorf("expected value to be present")
	} else if g, w := val, "scoped_val"; g != w {
		t.Errorf("value mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := state.SetValue("custom", "session_prop", "session_val", ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}
	if val, ok, err := state.GetValue("custom", "session_prop"); err != nil {
		t.Fatalf("GetValue failed: %v", err)
	} else if !ok {
		t.Errorf("expected value to be present")
	} else if g, w := val, "session_val"; g != w {
		t.Errorf("value mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConnectionState_Snapshot(t *testing.T) {
	t.Run("NilState", func(t *testing.T) {
		var state *ConnectionState
		if snap := state.Snapshot(); snap != nil {
			t.Errorf("Snapshot on nil state mismatch\nGot:  %v\nWant: <nil>", snap)
		}
	})

	t.Run("NilPropertyValueInSource", func(t *testing.T) {
		state := &ConnectionState{
			properties: map[string]ConnectionPropertyValue{
				"nil_prop": nil,
			},
		}
		snap := state.Snapshot()
		if snap == nil {
			t.Fatalf("expected non-nil snapshot, got nil")
		}
		if g, w := len(snap.properties), 0; g != w {
			t.Errorf("properties length mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("IsolationWhenNoStatementScopedProperties", func(t *testing.T) {
		prop := mustCreateInternalConnectionProperty(t, "scoped_prop", "default_val")
		state, err := NewConnectionState(TypeNonTransactional, nil, nil)
		if err != nil {
			t.Fatalf("failed to create connection state: %v", err)
		}

		snap := state.Snapshot()
		if snap == state {
			t.Errorf("expected Snapshot without statement-scoped properties to return a distinct instance for isolation")
		}

		var sink *ConnectionState
		allocs := testing.AllocsPerRun(100, func() {
			sink = state.Snapshot()
		})
		_ = sink
		if g, w := allocs, float64(2); g > w {
			t.Errorf("Snapshot allocation count mismatch\nGot:  %v\nWant: <= %v", g, w)
		}

		// Subsequent statement-scoped value set on state must not bleed into the snapshot
		if err := prop.SetStatementScopedValue(state, "statement_val"); err != nil {
			t.Fatalf("SetStatementScopedValue failed: %v", err)
		}
		if g, w := prop.GetValueOrDefault(snap), "default_val"; g != w {
			t.Errorf("snapshot was polluted by subsequent statement value\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := prop.GetValueOrDefault(state), "statement_val"; g != w {
			t.Errorf("state value mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("PreservesStatementScopedPropertiesAfterClear", func(t *testing.T) {
		prop := mustCreateInternalConnectionProperty(t, "scoped_prop", "default_val")
		state, err := NewConnectionState(TypeNonTransactional, nil, nil)
		if err != nil {
			t.Fatalf("failed to create connection state: %v", err)
		}

		if err := prop.SetStatementScopedValue(state, "custom_val"); err != nil {
			t.Fatalf("SetStatementScopedValue failed: %v", err)
		}

		snapshot := state.Snapshot()
		if snapshot == state {
			t.Fatalf("expected Snapshot with statement-scoped properties to return a distinct copy")
		}
		if g, w := prop.GetValueOrDefault(snapshot), "custom_val"; g != w {
			t.Errorf("snapshot value before clear mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := prop.GetValueOrDefault(state), "custom_val"; g != w {
			t.Errorf("state value before clear mismatch\nGot:  %v\nWant: %v", g, w)
		}

		// Clear statement-scoped values on the parent state.
		state.ClearStatementScopedValues()

		// Parent state should be back to default.
		if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
			t.Errorf("state value after clear mismatch\nGot:  %v\nWant: %v", g, w)
		}
		// Snapshot should still retain the statement-scoped value!
		if g, w := prop.GetValueOrDefault(snapshot), "custom_val"; g != w {
			t.Errorf("snapshot value after clear mismatch\nGot:  %v\nWant: %v", g, w)
		}

		// Setting a new statement-scoped value on parent state does not affect snapshot.
		if err := prop.SetStatementScopedValue(state, "second_val"); err != nil {
			t.Fatalf("SetStatementScopedValue failed: %v", err)
		}
		if g, w := prop.GetValueOrDefault(state), "second_val"; g != w {
			t.Errorf("state value after second set mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := prop.GetValueOrDefault(snapshot), "custom_val"; g != w {
			t.Errorf("snapshot value after second set mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("InPlaceMutationIsolationBeforeClear", func(t *testing.T) {
		prop := mustCreateInternalConnectionProperty(t, "scoped_prop", "default_val")
		state, err := NewConnectionState(TypeNonTransactional, nil, nil)
		if err != nil {
			t.Fatalf("failed to create connection state: %v", err)
		}

		if err := prop.SetStatementScopedValue(state, "first_val"); err != nil {
			t.Fatalf("SetStatementScopedValue failed: %v", err)
		}

		snapshot := state.Snapshot()

		// Mutate in place on state WITHOUT calling ClearStatementScopedValues first
		if err := prop.SetStatementScopedValue(state, "mutated_in_place"); err != nil {
			t.Fatalf("SetStatementScopedValue failed: %v", err)
		}

		// Snapshot must retain first_val because Snapshot deep-copied the property value
		if g, w := prop.GetValueOrDefault(snapshot), "first_val"; g != w {
			t.Errorf("snapshot value mutated in-place\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := prop.GetValueOrDefault(state), "mutated_in_place"; g != w {
			t.Errorf("state value mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("IsolatesSessionProperties", func(t *testing.T) {
		prop := CreateConnectionProperty("session_prop", "Session property description", "default_val", false, nil, ContextUser, noop)
		state, err := NewConnectionState(TypeNonTransactional, map[string]ConnectionProperty{prop.Key(): prop}, nil)
		if err != nil {
			t.Fatalf("failed to create connection state: %v", err)
		}
		if err := prop.SetValue(state, "session_val_1", ContextUser); err != nil {
			t.Fatalf("SetValue failed: %v", err)
		}

		snapshot := state.Snapshot()
		if err := prop.SetValue(state, "session_val_2", ContextUser); err != nil {
			t.Fatalf("SetValue failed: %v", err)
		}

		if g, w := prop.GetValueOrDefault(snapshot), "session_val_1"; g != w {
			t.Errorf("snapshot session property mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := prop.GetValueOrDefault(state), "session_val_2"; g != w {
			t.Errorf("state session property mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("IsolatesTransactionAndLocalProperties", func(t *testing.T) {
		prop := CreateConnectionProperty("tx_prop", "Transaction property description", "default_val", false, nil, ContextUser, noop)
		state, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{prop.Key(): prop}, nil)
		if err != nil {
			t.Fatalf("failed to create connection state: %v", err)
		}
		if err := state.Begin(); err != nil {
			t.Fatalf("Begin failed: %v", err)
		}
		if err := prop.SetValue(state, "tx_val_1", ContextUser); err != nil {
			t.Fatalf("SetValue failed: %v", err)
		}
		if err := prop.SetLocalValue(state, "local_val_1"); err != nil {
			t.Fatalf("SetLocalValue failed: %v", err)
		}

		snapshot := state.Snapshot()

		// Mutate local property on parent state.
		if err := prop.SetLocalValue(state, "local_val_2"); err != nil {
			t.Fatalf("SetLocalValue failed: %v", err)
		}
		if g, w := prop.GetValueOrDefault(snapshot), "local_val_1"; g != w {
			t.Errorf("snapshot local property mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := prop.GetValueOrDefault(state), "local_val_2"; g != w {
			t.Errorf("state local property mismatch\nGot:  %v\nWant: %v", g, w)
		}

		// Rollback parent state transaction; snapshot should preserve its snapshotted values.
		if err := state.Rollback(); err != nil {
			t.Fatalf("Rollback failed: %v", err)
		}
		if g, w := prop.GetValueOrDefault(snapshot), "local_val_1"; g != w {
			t.Errorf("snapshot property after state rollback mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
			t.Errorf("state property after rollback mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("IsolatesReset", func(t *testing.T) {
		prop := CreateConnectionProperty("reset_prop", "Reset property description", "default_val", false, nil, ContextUser, noop)
		state, err := NewConnectionState(TypeNonTransactional, map[string]ConnectionProperty{prop.Key(): prop}, nil)
		if err != nil {
			t.Fatalf("failed to create connection state: %v", err)
		}
		if err := prop.SetValue(state, "custom_val", ContextUser); err != nil {
			t.Fatalf("SetValue failed: %v", err)
		}

		snapshot := state.Snapshot()

		if err := state.Reset(ContextUser); err != nil {
			t.Fatalf("Reset failed: %v", err)
		}

		if g, w := prop.GetValueOrDefault(snapshot), "custom_val"; g != w {
			t.Errorf("snapshot property after reset mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := prop.GetValueOrDefault(state), "default_val"; g != w {
			t.Errorf("state property after reset mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("IsolatesAliases", func(t *testing.T) {
		prop1 := CreateConnectionProperty("target_prop1", "Target 1", "val1", true, nil, ContextUser, noop)
		prop2 := CreateConnectionProperty("target_prop2", "Target 2", "val2", true, nil, ContextUser, noop)
		state, err := NewConnectionState(TypeNonTransactional, map[string]ConnectionProperty{
			prop1.Key(): prop1,
			prop2.Key(): prop2,
		}, nil)
		if err != nil {
			t.Fatalf("failed to create connection state: %v", err)
		}
		state.AddAlias("alias1", prop1.Key(), false)

		snapshot := state.Snapshot()

		state.AddAlias("alias2", prop2.Key(), false)

		// State can resolve alias2, snapshot cannot.
		if _, ok, err := state.GetValue("", "alias2"); err != nil || !ok {
			t.Errorf("state failed to resolve alias2: ok=%v, err=%v", ok, err)
		}
		if _, ok, _ := snapshot.GetValue("", "alias2"); ok {
			t.Errorf("expected snapshot to fail resolving alias2 added after snapshot")
		}
	})
}

func TestExtractValues_SkipsInternalProperties(t *testing.T) {
	internalProp := mustCreateInternalConnectionProperty(t, "internal_prop", "default_internal")
	userProp := CreateConnectionProperty("user_prop", "Test user property", "default_user", false, nil, ContextUser, noop)

	properties := map[string]ConnectionProperty{
		internalProp.Key(): internalProp,
		userProp.Key():     userProp,
	}

	values := map[string]string{
		"internal_prop": "attempted_internal_override",
		"user_prop":     "user_override",
	}

	extracted, err := ExtractValues(properties, values)
	if err != nil {
		t.Fatalf("ExtractValues failed: %v", err)
	}

	if _, ok := extracted[internalProp.Key()]; ok {
		t.Errorf("expected internal property to be skipped in ExtractValues, but found key %q", internalProp.Key())
	}
	if userVal, ok := extracted[userProp.Key()]; !ok {
		t.Errorf("expected user property %q to be extracted", userProp.Key())
	} else if val, err := userVal.GetValue(); err != nil {
		t.Fatalf("GetValue failed: %v", err)
	} else if g, w := val, "user_override"; g != w {
		t.Errorf("extracted value mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConnectionState_Snapshot_SetValueOnEmptyState(t *testing.T) {
	tests := []struct {
		name      string
		stateType Type
		inTx      bool
	}{
		{
			name:      "NonTransactional",
			stateType: TypeNonTransactional,
			inTx:      false,
		},
		{
			name:      "TransactionalOutsideTx",
			stateType: TypeTransactional,
			inTx:      false,
		},
		{
			name:      "TransactionalInTxAndCommit",
			stateType: TypeTransactional,
			inTx:      true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state, err := NewConnectionState(tc.stateType, nil, nil)
			if err != nil {
				t.Fatalf("failed to create connection state: %v", err)
			}
			snap := state.Snapshot()
			if snap == nil {
				t.Fatalf("expected non-nil snapshot, got nil")
			}

			if tc.inTx {
				if err := snap.Begin(); err != nil {
					t.Fatalf("Begin failed: %v", err)
				}
			}

			if err := snap.SetValue("ext", "prop", "v", ContextUser); err != nil {
				t.Fatalf("SetValue on snapshot failed: %v", err)
			}

			if tc.inTx {
				if err := snap.Commit(); err != nil {
					t.Fatalf("Commit on snapshot failed: %v", err)
				}
			}

			val, ok, err := snap.GetValue("ext", "prop")
			if err != nil {
				t.Fatalf("GetValue on snapshot failed: %v", err)
			}
			if !ok {
				t.Fatalf("expected property to be set on snapshot")
			}
			if g, w := val, "v"; g != w {
				t.Errorf("snapshot value mismatch\nGot:  %v\nWant: %v", g, w)
			}

			if _, ok, _ := state.GetValue("ext", "prop"); ok {
				t.Errorf("expected parent state not to have property set on snapshot")
			}
		})
	}
}

func TestExtractValues_SkipsNilProperty(t *testing.T) {
	prop := CreateConnectionProperty("valid_prop", "Valid property", "default_val", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"nil_prop": nil,
		prop.Key(): prop,
	}
	values := map[string]string{
		"valid_prop": "custom_val",
	}
	extracted, err := ExtractValues(properties, values)
	if err != nil {
		t.Fatalf("ExtractValues failed: %v", err)
	}
	if g, w := len(extracted), 1; g != w {
		t.Errorf("extracted length mismatch\nGot:  %v\nWant: %v", g, w)
	}
	propVal, ok := extracted[prop.Key()]
	if !ok {
		t.Fatalf("expected %q to be extracted", prop.Key())
	}
	val, err := propVal.GetValue()
	if err != nil {
		t.Fatalf("GetValue failed: %v", err)
	}
	if g, w := val, "custom_val"; g != w {
		t.Errorf("extracted value mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestNewConnectionState_SkipsNilEntries(t *testing.T) {
	propDefault := CreateConnectionProperty("default_prop", "Default property", "default_val", false, nil, ContextUser, noop)
	propInitial := CreateConnectionProperty("initial_prop", "Initial property", "default_val", false, nil, ContextUser, noop)
	properties := map[string]ConnectionProperty{
		"nil_prop":        nil,
		propDefault.Key(): propDefault,
		propInitial.Key(): propInitial,
	}
	initialValues := map[string]ConnectionPropertyValue{
		"nil_initial":     nil,
		propInitial.Key(): propInitial.CreateTypedInitialValue("initial_val"),
	}
	state, err := NewConnectionState(TypeTransactional, properties, initialValues)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	if g, w := propDefault.GetValueOrDefault(state), "default_val"; g != w {
		t.Errorf("default property value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propInitial.GetValueOrDefault(state), "initial_val"; g != w {
		t.Errorf("initial property value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	for _, unknown := range []string{"nil_prop", "nil_initial"} {
		if _, _, err := state.GetValue("", unknown); status.Code(err) != codes.InvalidArgument {
			t.Errorf("error code for %q mismatch\nGot:  %v\nWant: %v", unknown, status.Code(err), codes.InvalidArgument)
		}
	}
}

func TestConnectionState_NilReceiver_ReturnsError(t *testing.T) {
	var state *ConnectionState
	tests := []struct {
		name string
		fn   func() error
	}{
		{
			name: "GetValue",
			fn: func() error {
				val, ok, err := state.GetValue("ext", "prop")
				if g, w := val, any(nil); g != w {
					t.Errorf("value mismatch\nGot:  %v\nWant: %v", g, w)
				}
				if g, w := ok, false; g != w {
					t.Errorf("ok mismatch\nGot:  %v\nWant: %v", g, w)
				}
				return err
			},
		},
		{
			name: "FindProperty",
			fn: func() error {
				prop, err := state.FindProperty("ext", "prop")
				if g, w := prop, ConnectionProperty(nil); g != w {
					t.Errorf("property mismatch\nGot:  %v\nWant: %v", g, w)
				}
				return err
			},
		},
		{
			name: "SetValue",
			fn:   func() error { return state.SetValue("ext", "prop", "v", ContextUser) },
		},
		{
			name: "SetLocalValue",
			fn:   func() error { return state.SetLocalValue("ext", "prop", "v", false) },
		},
		{
			name: "SetStatementScopedValue",
			fn:   func() error { return state.SetStatementScopedValue("ext", "prop", "v") },
		},
		{
			name: "CheckInErrorTxState",
			fn:   func() error { return state.CheckInErrorTxState(false) },
		},
		{
			name: "Begin",
			fn:   func() error { return state.Begin() },
		},
		{
			name: "Commit",
			fn:   func() error { return state.Commit() },
		},
		{
			name: "Rollback",
			fn:   func() error { return state.Rollback() },
		},
		{
			name: "Reset",
			fn:   func() error { return state.Reset(ContextUser) },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.fn()
			if err == nil {
				t.Fatalf("expected error for nil ConnectionState, got nil")
			}
			if g, w := status.Code(err), codes.InvalidArgument; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConnectionState_NilReceiver_AccessorsAndMutators(t *testing.T) {
	var state *ConnectionState
	state.AddAlias("alias", "target", false)
	state.SetInErrorTxBehavior(InErrorTxBehaviorEnforceInErrorState)
	state.SetTransactionFailed()
	state.SetTransactionActive()
	state.ClearStatementScopedValues()

	if g, w := state.InTransaction(), false; g != w {
		t.Errorf("InTransaction mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := state.TransactionState(), TransactionStateIdle; g != w {
		t.Errorf("TransactionState mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := state.InErrorTxBehavior(), InErrorTxBehaviorDefault; g != w {
		t.Errorf("InErrorTxBehavior mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := state.Snapshot(), (*ConnectionState)(nil); g != w {
		t.Errorf("Snapshot mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestCreateReadOnlyConnectionProperty_UserMutationsRejected(t *testing.T) {
	t.Parallel()

	prop := CreateReadOnlyConnectionProperty("read_only_prop", "Read-only test property", "default_val", true, nil, ContextUser)
	properties := map[string]ConnectionProperty{
		prop.Key(): prop,
	}

	tests := []struct {
		name      string
		stateType Type
		inTx      bool
		exec      func(state *ConnectionState) error
	}{
		{
			name:      "SetValue_Literal_NonTx",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetValue("", prop.Key(), "other", ContextUser) },
		},
		{
			name:      "SetValue_Null_NonTx",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetValue("", prop.Key(), "null", ContextUser) },
		},
		{
			name:      "SetValue_NULL_Uppercase_Tx",
			stateType: TypeTransactional,
			inTx:      true,
			exec:      func(state *ConnectionState) error { return state.SetValue("", prop.Key(), " NULL ", ContextUser) },
		},
		{
			name:      "SetValue_Default_NonTx",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetValue("", prop.Key(), "default", ContextUser) },
		},
		{
			name:      "SetValue_DEFAULT_Uppercase_Tx",
			stateType: TypeTransactional,
			inTx:      true,
			exec:      func(state *ConnectionState) error { return state.SetValue("", prop.Key(), " DEFAULT ", ContextUser) },
		},
		{
			name:      "SetValue_CaseInsensitiveName",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetValue("", "READ_ONLY_PROP", "null", ContextUser) },
		},
		{
			name:      "SetLocalValue_Null_OutsideTx",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "null", false) },
		},
		{
			name:      "SetLocalValue_Default_OutsideTx",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "default", false) },
		},
		{
			name:      "SetLocalValue_Null_InTx",
			stateType: TypeTransactional,
			inTx:      true,
			exec:      func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "null", false) },
		},
		{
			name:      "SetLocalValue_Default_InTx",
			stateType: TypeTransactional,
			inTx:      true,
			exec:      func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "default", true) },
		},
		{
			name:      "SetValue_ContextStartup",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetValue("", prop.Key(), "other", ContextStartup) },
		},
		{
			name:      "SetLocalValue_Literal_InTx",
			stateType: TypeTransactional,
			inTx:      true,
			exec:      func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "other", false) },
		},
		{
			name:      "SetLocalValue_Empty_OutsideTx",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "", false) },
		},
		{
			name:      "SetStatementScopedValue_Literal",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetStatementScopedValue("", prop.Key(), "other") },
		},
		{
			name:      "SetStatementScopedValue_Null",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetStatementScopedValue("", prop.Key(), "null") },
		},
		{
			name:      "SetStatementScopedValue_Default",
			stateType: TypeNonTransactional,
			exec:      func(state *ConnectionState) error { return state.SetStatementScopedValue("", prop.Key(), "default") },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			initialValues := map[string]ConnectionPropertyValue{
				prop.Key(): prop.CreateTypedInitialValue("initial_val"),
			}
			state, err := NewConnectionState(tc.stateType, properties, initialValues)
			if err != nil {
				t.Fatalf("NewConnectionState failed: %v", err)
			}
			if err := prop.SetValue(state, "runtime_val", ContextUser); err != nil {
				t.Fatalf("internal SetValue failed: %v", err)
			}
			if tc.inTx {
				if err := state.Begin(); err != nil {
					t.Fatalf("Begin failed: %v", err)
				}
			}

			err = tc.exec(state)
			if err == nil {
				t.Fatalf("expected error for read-only property mutation, got nil")
			}
			if g, w := status.Code(err), codes.FailedPrecondition; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := err.Error(), "rpc error: code = FailedPrecondition desc = property read_only_prop is read-only"; g != w {
				t.Errorf("error message mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := prop.GetValueOrDefault(state), "runtime_val"; g != w {
				t.Errorf("property value modified despite error\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestCreateReadOnlyConnectionProperty_ExtractValuesAndConvert(t *testing.T) {
	t.Parallel()

	roProp := CreateReadOnlyConnectionProperty("read_only_prop", "Read-only test property", "default_val", true, nil, ContextUser)
	rwProp := CreateConnectionProperty("writable_prop", "Writable test property", "default_rw", true, nil, ContextUser, ConvertString)
	properties := map[string]ConnectionProperty{
		roProp.Key(): roProp,
		rwProp.Key(): rwProp,
	}

	// Absent read-only key must succeed and still extract sibling writable properties.
	extracted, err := ExtractValues(properties, map[string]string{"writable_prop": "custom_rw"})
	if err != nil {
		t.Fatalf("ExtractValues failed when read-only key absent: %v", err)
	}
	if g, w := len(extracted), 1; g != w {
		t.Errorf("extracted count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if _, exists := extracted[roProp.Key()]; exists {
		t.Errorf("unexpected read-only property in extracted values")
	}
	if propVal, ok := extracted[rwProp.Key()]; !ok {
		t.Errorf("expected writable_prop to be extracted")
	} else if val, err := propVal.GetValue(); err != nil {
		t.Fatalf("GetValue failed: %v", err)
	} else if g, w := val, "custom_rw"; g != w {
		t.Errorf("writable_prop value mismatch\nGot:  %v\nWant: %v", g, w)
	}

	wantErr := "rpc error: code = FailedPrecondition desc = property read_only_prop is read-only"
	for _, value := range []string{"anything", "null", "default", ""} {
		_, err := roProp.Convert(value)
		if err == nil {
			t.Errorf("Convert(%q): expected error, got nil", value)
			continue
		}
		if g, w := status.Code(err), codes.FailedPrecondition; g != w {
			t.Errorf("Convert(%q) error code mismatch\nGot:  %v\nWant: %v", value, g, w)
		}
		if g, w := err.Error(), wantErr; g != w {
			t.Errorf("Convert(%q) error message mismatch\nGot:  %v\nWant: %v", value, g, w)
		}
	}

	for _, key := range []string{"read_only_prop", "readonlyprop"} {
		for _, value := range []string{"null", "default", "anything", ""} {
			_, err := ExtractValues(properties, map[string]string{key: value})
			if err == nil {
				t.Errorf("ExtractValues(%q=%q): expected error, got nil", key, value)
				continue
			}
			if g, w := status.Code(err), codes.FailedPrecondition; g != w {
				t.Errorf("ExtractValues(%q=%q) error code mismatch\nGot:  %v\nWant: %v", key, value, g, w)
			}
			if g, w := err.Error(), wantErr; g != w {
				t.Errorf("ExtractValues(%q=%q) error message mismatch\nGot:  %v\nWant: %v", key, value, g, w)
			}
		}
	}
}

func TestCreateReadOnlyConnectionProperty_InternalSetAndResetAllowed(t *testing.T) {
	t.Parallel()

	userRO := CreateReadOnlyConnectionProperty("user_ro", "User-context read-only", "", false, nil, ContextUser)
	startupRO := CreateReadOnlyConnectionProperty("startup_ro", "Startup-context read-only", "unset", false, nil, ContextStartup)
	properties := map[string]ConnectionProperty{
		userRO.Key():    userRO,
		startupRO.Key(): startupRO,
	}
	initialValues := map[string]ConnectionPropertyValue{
		startupRO.Key(): startupRO.CreateTypedInitialValue("POSTGRESQL"),
	}

	state, err := NewConnectionState(TypeTransactional, properties, initialValues)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	if err := userRO.SetValue(state, "runtime_val", ContextUser); err != nil {
		t.Fatalf("internal SetValue failed: %v", err)
	}
	if g, w := userRO.GetValueOrDefault(state), "runtime_val"; g != w {
		t.Errorf("user_ro mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := state.Reset(ContextUser); err != nil {
		t.Fatalf("Reset(ContextUser) failed: %v", err)
	}
	if val, hasVal, err := userRO.GetValueOrError(state); err != nil {
		t.Fatalf("GetValueOrError failed: %v", err)
	} else {
		if g, w := val, ""; g != w {
			t.Errorf("user_ro after Reset(ContextUser) mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := hasVal, false; g != w {
			t.Errorf("user_ro HasValue after Reset(ContextUser) mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}
	if g, w := startupRO.GetValueOrDefault(state), "POSTGRESQL"; g != w {
		t.Errorf("startup_ro after Reset(ContextUser) mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// ContextStartup update is allowed via ContextStartup and restored to initial value by Reset(ContextStartup).
	if err := startupRO.SetValue(state, "GOOGLE_STANDARD_SQL", ContextStartup); err != nil {
		t.Fatalf("startupRO.SetValue(ContextStartup) failed: %v", err)
	}
	if g, w := startupRO.GetValueOrDefault(state), "GOOGLE_STANDARD_SQL"; g != w {
		t.Errorf("startup_ro after SetValue(ContextStartup) mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := state.Reset(ContextStartup); err != nil {
		t.Fatalf("Reset(ContextStartup) failed: %v", err)
	}
	if g, w := startupRO.GetValueOrDefault(state), "POSTGRESQL"; g != w {
		t.Errorf("startup_ro after Reset(ContextStartup) mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConnectionState_StartupProperty_NullAndDefaultRejected(t *testing.T) {
	t.Parallel()

	prop := CreateConnectionProperty("startup_prop", "Startup property", "initial", false, nil, ContextStartup, noop)
	properties := map[string]ConnectionProperty{
		prop.Key(): prop,
	}

	tests := []struct {
		name string
		inTx bool
		exec func(state *ConnectionState) error
	}{
		{
			name: "SetValue_Null",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetValue("", prop.Key(), "null", ContextUser) },
		},
		{
			name: "SetValue_Default",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetValue("", prop.Key(), "default", ContextUser) },
		},
		{
			name: "SetLocalValue_Null_InTx",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "null", false) },
		},
		{
			name: "SetLocalValue_Default_InTx",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "default", false) },
		},
		{
			name: "SetLocalValue_Null_OutsideTx",
			inTx: false,
			exec: func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "null", false) },
		},
		{
			name: "SetLocalValue_Default_OutsideTx",
			inTx: false,
			exec: func(state *ConnectionState) error { return state.SetLocalValue("", prop.Key(), "default", false) },
		},
		{
			name: "SetStatementScopedValue_Null",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetStatementScopedValue("", prop.Key(), "null") },
		},
		{
			name: "SetStatementScopedValue_Default",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetStatementScopedValue("", prop.Key(), "default") },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			state, err := NewConnectionState(TypeTransactional, properties, map[string]ConnectionPropertyValue{
				prop.Key(): prop.CreateTypedInitialValue("configured"),
			})
			if err != nil {
				t.Fatalf("NewConnectionState failed: %v", err)
			}
			if tc.inTx {
				if err := state.Begin(); err != nil {
					t.Fatalf("Begin failed: %v", err)
				}
			}
			err = tc.exec(state)
			if g, w := status.Code(err), codes.FailedPrecondition; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := prop.GetValueOrDefault(state), "configured"; g != w {
				t.Errorf("startup_prop value modified despite error\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConnectionState_ReadOnlyAlias_NullAndDefaultRejected(t *testing.T) {
	t.Parallel()

	prop := CreateConnectionProperty("target_prop", "Target property", "default_val", true, nil, ContextUser, ConvertString)
	properties := map[string]ConnectionProperty{
		prop.Key(): prop,
	}

	tests := []struct {
		name string
		inTx bool
		exec func(state *ConnectionState) error
	}{
		{
			name: "SetValue_Null",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetValue("", "alias_ro", "null", ContextUser) },
		},
		{
			name: "SetValue_Default",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetValue("", "alias_ro", "default", ContextUser) },
		},
		{
			name: "SetValue_MixedCaseAlias",
			inTx: false,
			exec: func(state *ConnectionState) error { return state.SetValue("", "ALIAS_RO", "null", ContextUser) },
		},
		{
			name: "SetLocalValue_Null_InTx",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetLocalValue("", "alias_ro", "null", false) },
		},
		{
			name: "SetLocalValue_Default_InTx",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetLocalValue("", "alias_ro", "default", true) },
		},
		{
			name: "SetLocalValue_Null_OutsideTx",
			inTx: false,
			exec: func(state *ConnectionState) error { return state.SetLocalValue("", "alias_ro", "null", false) },
		},
		{
			name: "SetLocalValue_Default_OutsideTx",
			inTx: false,
			exec: func(state *ConnectionState) error { return state.SetLocalValue("", "alias_ro", "default", false) },
		},
		{
			name: "SetStatementScopedValue_Null",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetStatementScopedValue("", "alias_ro", "null") },
		},
		{
			name: "SetStatementScopedValue_Default",
			inTx: true,
			exec: func(state *ConnectionState) error { return state.SetStatementScopedValue("", "alias_ro", "default") },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			state, err := NewConnectionState(TypeTransactional, properties, nil)
			if err != nil {
				t.Fatalf("NewConnectionState failed: %v", err)
			}
			state.AddAlias("alias_ro", prop.Key(), true)
			if err := state.SetValue("", prop.Key(), "custom_val", ContextUser); err != nil {
				t.Fatalf("SetValue on target failed: %v", err)
			}
			if tc.inTx {
				if err := state.Begin(); err != nil {
					t.Fatalf("Begin failed: %v", err)
				}
			}
			err = tc.exec(state)
			if g, w := status.Code(err), codes.InvalidArgument; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := prop.GetValueOrDefault(state), "custom_val"; g != w {
				t.Errorf("target_prop value modified despite error\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConnectionProperty_ReadOnlyFlagAndConverter(t *testing.T) {
	t.Parallel()

	roProp := CreateReadOnlyConnectionProperty("ro_prop", "Read-only", "", false, nil, ContextUser)
	rwProp := CreateConnectionProperty("rw_prop", "Read-write", "", false, nil, ContextUser, ConvertString)
	internalProp := mustCreateInternalConnectionProperty(t, "internal_prop", "")

	if g, w := roProp.ReadOnly(), true; g != w {
		t.Errorf("roProp.ReadOnly() mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := rwProp.ReadOnly(), false; g != w {
		t.Errorf("rwProp.ReadOnly() mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := internalProp.ReadOnly(), false; g != w {
		t.Errorf("internalProp.ReadOnly() mismatch\nGot:  %v\nWant: %v", g, w)
	}

	converter := CreateReadOnlyConverter[string]("legacy_ro")
	_, err := converter("anything")
	if err == nil {
		t.Fatalf("CreateReadOnlyConverter: expected error, got nil")
	}
	if g, w := status.Code(err), codes.FailedPrecondition; g != w {
		t.Errorf("CreateReadOnlyConverter error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := err.Error(), "rpc error: code = FailedPrecondition desc = property legacy_ro is read-only"; g != w {
		t.Errorf("CreateReadOnlyConverter error message mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestCreateReadOnlyConnectionProperty_StartupContextBlocksRuntimeSetValue(t *testing.T) {
	t.Parallel()

	startupRO := CreateReadOnlyConnectionProperty("startup_ro", "Startup read-only", "default", false, nil, ContextStartup)
	state, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{
		startupRO.Key(): startupRO,
	}, map[string]ConnectionPropertyValue{
		startupRO.Key(): startupRO.CreateTypedInitialValue("POSTGRESQL"),
	})
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}

	// String-based ConnectionState setters must report the read-only error (not the Startup context error).
	wantROErr := "rpc error: code = FailedPrecondition desc = property startup_ro is read-only"
	for _, err := range []error{
		state.SetValue("", startupRO.Key(), "GOOGLE_STANDARD_SQL", ContextUser),
		state.SetValue("", startupRO.Key(), "null", ContextUser),
		state.SetValue("", startupRO.Key(), "default", ContextStartup),
		state.SetLocalValue("", startupRO.Key(), "null", false),
		state.SetStatementScopedValue("", startupRO.Key(), "default"),
	} {
		if err == nil {
			t.Errorf("string setter: expected error, got nil")
			continue
		}
		if g, w := status.Code(err), codes.FailedPrecondition; g != w {
			t.Errorf("string setter error code mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := err.Error(), wantROErr; g != w {
			t.Errorf("string setter error message mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}

	if g, w := status.Code(startupRO.SetValue(state, "GOOGLE_STANDARD_SQL", ContextUser)), codes.FailedPrecondition; g != w {
		t.Errorf("SetValue(ContextUser) error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := status.Code(startupRO.SetDefaultValue(state, ContextUser)), codes.FailedPrecondition; g != w {
		t.Errorf("SetDefaultValue(ContextUser) error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := status.Code(startupRO.ResetValue(state, ContextUser)), codes.FailedPrecondition; g != w {
		t.Errorf("ResetValue(ContextUser) error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := status.Code(startupRO.SetLocalValue(state, "GOOGLE_STANDARD_SQL")), codes.FailedPrecondition; g != w {
		t.Errorf("SetLocalValue error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := status.Code(startupRO.SetStatementScopedValue(state, "GOOGLE_STANDARD_SQL")), codes.FailedPrecondition; g != w {
		t.Errorf("SetStatementScopedValue error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := startupRO.GetValueOrDefault(state), "POSTGRESQL"; g != w {
		t.Errorf("startup_ro value modified\nGot:  %v\nWant: %v", g, w)
	}
}

func TestCreateReadOnlyConnectionProperty_ValidValuesAndTransactionalCommitRollback(t *testing.T) {
	t.Parallel()

	prop := CreateReadOnlyConnectionProperty("ro_enum", "Read-only enum", "A", true, []string{"A", "B"}, ContextUser)
	state, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{
		prop.Key(): prop,
	}, nil)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}

	if g, w := status.Code(prop.SetValue(state, "INVALID", ContextUser)), codes.InvalidArgument; g != w {
		t.Errorf("invalid value error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := state.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if err := prop.SetValue(state, "B", ContextUser); err != nil {
		t.Fatalf("SetValue('B') in tx failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "B"; g != w {
		t.Errorf("in-tx value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := state.Rollback(); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "A"; g != w {
		t.Errorf("after rollback value mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := state.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if err := prop.SetValue(state, "B", ContextUser); err != nil {
		t.Fatalf("SetValue('B') in tx failed: %v", err)
	}
	if err := state.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "B"; g != w {
		t.Errorf("after commit value mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestCreateReadOnlyConnectionProperty_NonReadOnlyAliasRejected(t *testing.T) {
	t.Parallel()

	prop := CreateReadOnlyConnectionProperty("ro_target", "Read-only target", "initial", true, nil, ContextUser)
	properties := map[string]ConnectionProperty{
		prop.Key(): prop,
	}

	tests := []struct {
		name string
		exec func(state *ConnectionState) error
	}{
		{
			name: "SetLiteral",
			exec: func(state *ConnectionState) error { return state.SetValue("", "alias_rw", "other", ContextUser) },
		},
		{
			name: "SetNull",
			exec: func(state *ConnectionState) error { return state.SetValue("", "alias_rw", "null", ContextUser) },
		},
		{
			name: "SetDefault",
			exec: func(state *ConnectionState) error { return state.SetValue("", "alias_rw", "default", ContextUser) },
		},
		{
			name: "SetLocalNull",
			exec: func(state *ConnectionState) error { return state.SetLocalValue("", "alias_rw", "null", false) },
		},
		{
			name: "SetStatementScopedDefault",
			exec: func(state *ConnectionState) error { return state.SetStatementScopedValue("", "alias_rw", "default") },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			state, err := NewConnectionState(TypeTransactional, properties, nil)
			if err != nil {
				t.Fatalf("NewConnectionState failed: %v", err)
			}
			state.AddAlias("alias_rw", prop.Key(), false)
			if err := prop.SetValue(state, "runtime_val", ContextUser); err != nil {
				t.Fatalf("SetValue failed: %v", err)
			}

			err = tc.exec(state)
			if g, w := status.Code(err), codes.FailedPrecondition; g != w {
				t.Errorf("alias mutation error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := prop.GetValueOrDefault(state), "runtime_val"; g != w {
				t.Errorf("target property modified despite error\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestCreateReadOnlyConnectionProperty_SnapshotEnforcesReadOnly(t *testing.T) {
	t.Parallel()

	prop := CreateReadOnlyConnectionProperty("ro_target", "Read-only target", "initial", true, nil, ContextUser)
	state, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{
		prop.Key(): prop,
	}, nil)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	if err := prop.SetValue(state, "runtime_val", ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}

	snap := state.Snapshot()
	for _, err := range []error{
		snap.SetValue("", prop.Key(), "other", ContextUser),
		snap.SetValue("", prop.Key(), "null", ContextUser),
		snap.SetValue("", prop.Key(), "default", ContextUser),
		snap.SetLocalValue("", prop.Key(), "null", false),
		snap.SetStatementScopedValue("", prop.Key(), "default"),
	} {
		if g, w := status.Code(err), codes.FailedPrecondition; g != w {
			t.Errorf("snapshot mutation error code mismatch\nGot:  %v\nWant: %v", g, w)
		}
	}
	if g, w := prop.GetValueOrDefault(snap), "runtime_val"; g != w {
		t.Errorf("snapshot value mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestCreateReadOnlyConnectionProperty_ExtensionWithSameNameIsolated(t *testing.T) {
	t.Parallel()

	prop := CreateReadOnlyConnectionProperty("ro_target", "Read-only target", "initial", true, nil, ContextUser)
	state, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{
		prop.Key(): prop,
	}, nil)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	if err := prop.SetValue(state, "runtime_val", ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}

	if err := state.SetValue("custom", prop.Key(), "ext_val", ContextUser); err != nil {
		t.Fatalf("extension SetValue failed: %v", err)
	}
	extVal, ok, err := state.GetValue("custom", prop.Key())
	if err != nil || !ok {
		t.Fatalf("extension GetValue failed: ok=%v, err=%v", ok, err)
	}
	if g, w := extVal, "ext_val"; g != w {
		t.Errorf("extension value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := prop.GetValueOrDefault(state), "runtime_val"; g != w {
		t.Errorf("target property corrupted by extension set\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConnectionState_PushStatementScopedValues(t *testing.T) {
	t.Parallel()

	var nilState *ConnectionState
	nilRestore := nilState.PushStatementScopedValues(false)
	nilRestore()
	nilRestoreInherit := nilState.PushStatementScopedValues(true)
	nilRestoreInherit()
	if g, w := nilState.HasStatementScopedValue(nil), false; g != w {
		t.Errorf("nilState.HasStatementScopedValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	prop := mustCreateInternalConnectionProperty(t, "scoped_prop", "default")
	otherProp := mustCreateInternalConnectionProperty(t, "other_scoped_prop", "other_default")
	state, err := NewConnectionState(TypeNonTransactional, nil, nil)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	if g, w := state.HasStatementScopedValue(prop), false; g != w {
		t.Errorf("HasStatementScopedValue before set mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := prop.SetStatementScopedValue(state, "outer"); err != nil {
		t.Fatalf("SetStatementScopedValue(outer) failed: %v", err)
	}
	if g, w := state.HasStatementScopedValue(prop), true; g != w {
		t.Errorf("HasStatementScopedValue after set mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Non-inheriting push clears inner scope and restores outer scope.
	restore := state.PushStatementScopedValues(false)
	if g, w := prop.GetValueOrDefault(state), "default"; g != w {
		t.Errorf("pushed value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := prop.SetStatementScopedValue(state, "inner"); err != nil {
		t.Fatalf("SetStatementScopedValue(inner) failed: %v", err)
	}
	if g, w := prop.GetValueOrDefault(state), "inner"; g != w {
		t.Errorf("inner value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	restore()
	if g, w := prop.GetValueOrDefault(state), "outer"; g != w {
		t.Errorf("restored value mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Inheriting push preserves outer values, isolates inner mutations, and drops inner additions on restore.
	restoreInherit := state.PushStatementScopedValues(true)
	if g, w := prop.GetValueOrDefault(state), "outer"; g != w {
		t.Errorf("inherited outer value mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := prop.SetStatementScopedValue(state, "overridden"); err != nil {
		t.Fatalf("SetStatementScopedValue(overridden) failed: %v", err)
	}
	if err := otherProp.SetStatementScopedValue(state, "inner_only"); err != nil {
		t.Fatalf("SetStatementScopedValue(inner_only) failed: %v", err)
	}
	restoreInherit()
	if g, w := prop.GetValueOrDefault(state), "outer"; g != w {
		t.Errorf("value after inheriting restore mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := state.HasStatementScopedValue(otherProp), false; g != w {
		t.Errorf("otherProp leaked after inheriting restore\nGot:  %v\nWant: %v", g, w)
	}

	// Calling restore a second time after clearing must be a no-op (idempotent).
	state.ClearStatementScopedValues()
	restore()
	restoreInherit()
	if g, w := prop.GetValueOrDefault(state), "default"; g != w {
		t.Errorf("second restore resurrected cleared statement-scoped value\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConnectionState_CommitAndRollback_PreserveStatementScopedValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		stateType Type
		commit    bool
	}{
		{name: "Transactional_Commit", stateType: TypeTransactional, commit: true},
		{name: "Transactional_Rollback", stateType: TypeTransactional, commit: false},
		{name: "NonTransactional_Commit", stateType: TypeNonTransactional, commit: true},
		{name: "NonTransactional_Rollback", stateType: TypeNonTransactional, commit: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			prop := mustCreateInternalConnectionProperty(t, "scoped_prop", "default")
			state, err := NewConnectionState(tc.stateType, nil, nil)
			if err != nil {
				t.Fatalf("NewConnectionState failed: %v", err)
			}
			if err := state.Begin(); err != nil {
				t.Fatalf("Begin failed: %v", err)
			}
			if err := prop.SetStatementScopedValue(state, "active"); err != nil {
				t.Fatalf("SetStatementScopedValue failed: %v", err)
			}

			if tc.commit {
				if err := state.Commit(); err != nil {
					t.Fatalf("Commit failed: %v", err)
				}
			} else {
				if err := state.Rollback(); err != nil {
					t.Fatalf("Rollback failed: %v", err)
				}
			}

			if g, w := prop.GetValueOrDefault(state), "active"; g != w {
				t.Errorf("statement-scoped value after tx end mismatch\nGot:  %v\nWant: %v", g, w)
			}

			state.ClearStatementScopedValues()
			if g, w := prop.GetValueOrDefault(state), "default"; g != w {
				t.Errorf("statement-scoped value after ClearStatementScopedValues mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConnectionState_StatementScopePolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		policy             StatementScopePolicy
		inTransaction      bool
		setLocal           bool
		wantValue          string
		wantHasScopedValue bool
	}{
		{
			name:               "allowed applies in autocommit mode",
			policy:             StatementScopeAllowed,
			inTransaction:      false,
			wantValue:          "statement",
			wantHasScopedValue: true,
		},
		{
			name:               "allowed overrides local inside transaction",
			policy:             StatementScopeAllowed,
			inTransaction:      true,
			setLocal:           true,
			wantValue:          "statement",
			wantHasScopedValue: true,
		},
		{
			name:               "autocommit-only applies outside transaction",
			policy:             StatementScopeAutocommitOnly,
			inTransaction:      false,
			wantValue:          "statement",
			wantHasScopedValue: true,
		},
		{
			name:               "autocommit-only falls back to transaction value inside transaction",
			policy:             StatementScopeAutocommitOnly,
			inTransaction:      true,
			wantValue:          "transaction",
			wantHasScopedValue: false,
		},
		{
			name:               "autocommit-only falls back to local value inside transaction",
			policy:             StatementScopeAutocommitOnly,
			inTransaction:      true,
			setLocal:           true,
			wantValue:          "local",
			wantHasScopedValue: false,
		},
		{
			name:               "ignored falls back to session value in autocommit mode",
			policy:             StatementScopeIgnored,
			inTransaction:      false,
			wantValue:          "session",
			wantHasScopedValue: false,
		},
		{
			name:               "ignored falls back to transaction value inside transaction",
			policy:             StatementScopeIgnored,
			inTransaction:      true,
			wantValue:          "transaction",
			wantHasScopedValue: false,
		},
		{
			name:               "ignored falls back to local value inside transaction",
			policy:             StatementScopeIgnored,
			inTransaction:      true,
			setLocal:           true,
			wantValue:          "local",
			wantHasScopedValue: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			property := CreateConnectionPropertyWithStatementScopePolicy("sample_prop", "sample", "default", true, nil, ContextUser, tc.policy, ConvertString)
			state, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{property.Key(): property}, nil)
			if err != nil {
				t.Fatalf("NewConnectionState failed: %v", err)
			}
			if err := property.SetValue(state, "session", ContextUser); err != nil {
				t.Fatalf("SetValue(session) failed: %v", err)
			}
			if tc.inTransaction {
				if err := state.Begin(); err != nil {
					t.Fatalf("Begin failed: %v", err)
				}
				if err := property.SetValue(state, "transaction", ContextUser); err != nil {
					t.Fatalf("SetValue(transaction) failed: %v", err)
				}
				if tc.setLocal {
					if err := property.SetLocalValue(state, "local"); err != nil {
						t.Fatalf("SetLocalValue failed: %v", err)
					}
				}
			}
			if err := property.SetStatementScopedValue(state, "statement"); err != nil {
				t.Fatalf("SetStatementScopedValue failed: %v", err)
			}

			snapshot := state.Snapshot()
			for _, candidate := range []*ConnectionState{state, snapshot} {
				if g, w := property.GetValueOrDefault(candidate), tc.wantValue; g != w {
					t.Errorf("GetValueOrDefault mismatch\nGot:  %q\nWant: %q", g, w)
				}
				gotErrVal, _, err := property.GetValueOrError(candidate)
				if err != nil {
					t.Fatalf("GetValueOrError failed: %v", err)
				}
				if g, w := gotErrVal, tc.wantValue; g != w {
					t.Errorf("GetValueOrError mismatch\nGot:  %q\nWant: %q", g, w)
				}
				propVal := property.GetConnectionPropertyValue(candidate)
				if propVal == nil {
					t.Fatalf("expected non-nil ConnectionPropertyValue")
				}
				rawVal, _ := propVal.GetValue()
				if g, w := rawVal, tc.wantValue; g != w {
					t.Errorf("GetConnectionPropertyValue mismatch\nGot:  %q\nWant: %q", g, w)
				}
				if g, w := candidate.HasStatementScopedValue(property), tc.wantHasScopedValue; g != w {
					t.Errorf("HasStatementScopedValue mismatch\nGot:  %v\nWant: %v", g, w)
				}
			}
		})
	}
}

func TestConnectionState_StatementScopeAutocommitOnly_TracksTransactionTransitions(t *testing.T) {
	t.Parallel()

	property := CreateConnectionPropertyWithStatementScopePolicy("sample_prop", "sample", "default", true, nil, ContextUser, StatementScopeAutocommitOnly, ConvertString)
	state, err := NewConnectionState(TypeTransactional, map[string]ConnectionProperty{property.Key(): property}, nil)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	if err := property.SetValue(state, "session", ContextUser); err != nil {
		t.Fatalf("SetValue failed: %v", err)
	}
	if err := property.SetStatementScopedValue(state, "statement"); err != nil {
		t.Fatalf("SetStatementScopedValue failed: %v", err)
	}
	if g, w := property.GetValueOrDefault(state), "statement"; g != w {
		t.Fatalf("before Begin mismatch\nGot:  %q\nWant: %q", g, w)
	}
	if err := state.Begin(); err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if g, w := property.GetValueOrDefault(state), "session"; g != w {
		t.Errorf("inside transaction mismatch\nGot:  %q\nWant: %q", g, w)
	}
	if err := state.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if g, w := property.GetValueOrDefault(state), "statement"; g != w {
		t.Errorf("after Commit mismatch\nGot:  %q\nWant: %q", g, w)
	}
}

func TestTypedConnectionProperty_NilReceiverSafety(t *testing.T) {
	t.Parallel()

	var nilProperty *TypedConnectionProperty[string]
	state, err := NewConnectionState(TypeNonTransactional, nil, nil)
	if err != nil {
		t.Fatalf("NewConnectionState failed: %v", err)
	}
	if g, w := nilProperty.GetValueOrDefault(state), ""; g != w {
		t.Errorf("GetValueOrDefault on nil property mismatch\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := nilProperty.StatementScopePolicy(), StatementScopeAllowed; g != w {
		t.Errorf("StatementScopePolicy on nil property mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g := nilProperty.GetConnectionPropertyValue(state); g != nil {
		t.Errorf("GetConnectionPropertyValue on nil property mismatch\nGot:  %v\nWant: <nil>", g)
	}
	if _, _, err := nilProperty.GetValueOrError(state); status.Code(err) != codes.InvalidArgument {
		t.Errorf("GetValueOrError on nil property code mismatch\nGot:  %v\nWant: %v", status.Code(err), codes.InvalidArgument)
	}
	if g, w := nilProperty.Key(), ""; g != w {
		t.Errorf("Key on nil property mismatch\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := state.HasStatementScopedValue(nilProperty), false; g != w {
		t.Errorf("HasStatementScopedValue on typed-nil property mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := status.Code(nilProperty.SetStatementScopedValue(state, "value")), codes.InvalidArgument; g != w {
		t.Errorf("SetStatementScopedValue on nil property code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := status.Code(nilProperty.SetStatementScopedUntypedValue(state, "value")), codes.InvalidArgument; g != w {
		t.Errorf("SetStatementScopedUntypedValue on nil property code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := status.Code(nilProperty.SetStatementScopedDefaultValue(state)), codes.InvalidArgument; g != w {
		t.Errorf("SetStatementScopedDefaultValue on nil property code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := status.Code(nilProperty.ResetStatementScopedValue(state)), codes.InvalidArgument; g != w {
		t.Errorf("ResetStatementScopedValue on nil property code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	property := CreateConnectionProperty("sample_prop", "sample", "default", true, nil, ContextUser, ConvertString)
	if g, w := property.GetValueOrDefault(nil), "default"; g != w {
		t.Errorf("GetValueOrDefault on nil state mismatch\nGot:  %q\nWant: %q", g, w)
	}
}
