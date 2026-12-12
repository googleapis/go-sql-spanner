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
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Type represents the type of ConnectionState that is used.
// ConnectionState can be either transactional or non-transactional.
// Transactional ConnectionState means that any changes to the state
// during a transaction will only be persisted and visible after the
// transaction if the transaction is committed.
// Non-transactional ConnectionState means that changes that are made
// to the state during a transaction are persisted directly and will
// be visible after the transaction regardless whether the transaction
// was committed or rolled back.
type Type int

const (
	// TypeDefault indicates that the default ConnectionState type of the database dialect should be used.
	// GoogleSQL uses non-transactional ConnectionState by default.
	// PostgreSQL uses transactional ConnectionState by default.
	TypeDefault Type = iota
	// TypeTransactional ConnectionState means that changes to the state during a transaction will only be
	// persisted and visible after the transaction if the transaction is committed.
	TypeTransactional
	// TypeNonTransactional ConnectionState means that changes to the state during a transaction are persisted
	// directly and remain visible after the transaction, regardless whether the transaction committed or not.
	TypeNonTransactional
)

// TransactionState represents the transaction readiness state of a connection,
// matching PostgreSQL ReadyForQuery status codes ('I', 'T', 'E').
type TransactionState rune

const (
	// TransactionStateIdle ('I'): Connection is idle, no transaction is active.
	TransactionStateIdle TransactionState = 'I'
	// TransactionStateTransaction ('T'): An implicit or explicit transaction is active.
	TransactionStateTransaction TransactionState = 'T'
	// TransactionStateFailed ('E'): The current transaction is aborted/failed.
	TransactionStateFailed TransactionState = 'E'
)

// InErrorTxBehavior defines how a ConnectionState behaves when a transaction enters an error state.
type InErrorTxBehavior int

const (
	InErrorTxBehaviorDefault InErrorTxBehavior = iota
	// InErrorTxBehaviorEnforceInErrorState rejects commands other than COMMIT/ROLLBACK in state 'E'.
	InErrorTxBehaviorEnforceInErrorState
	// InErrorTxBehaviorAllowCommands permits commands even after an execution error.
	InErrorTxBehaviorAllowCommands
)

// ConnectionState contains connection the state of a connection in a map.
type ConnectionState struct {
	connectionStateType       Type
	inTransaction             bool
	inErrorTxBehavior         InErrorTxBehavior
	txState                   TransactionState
	properties                map[string]ConnectionPropertyValue
	transactionProperties     map[string]ConnectionPropertyValue
	localProperties           map[string]ConnectionPropertyValue
	statementScopedProperties map[string]ConnectionPropertyValue
	aliases                   map[string]alias
}

// alias defines an alias for a connection property.
type alias struct {
	name     string
	target   string
	readOnly bool
}

var (
	errNilConnectionState    = status.Error(codes.InvalidArgument, "connection state is nil")
	errNilConnectionProperty = status.Error(codes.InvalidArgument, "connection property is nil")
)

// AddAlias adds a new alias for a connection property.
func (cs *ConnectionState) AddAlias(name, target string, readOnly bool) {
	if cs == nil {
		return
	}
	if cs.aliases == nil {
		cs.aliases = make(map[string]alias)
	}
	cs.aliases[strings.ToLower(name)] = alias{
		name:     name,
		target:   target,
		readOnly: readOnly,
	}
}

// ExtractValues extracts a map of ConnectionPropertyValue from a map of strings.
// The converter function that is registered for the corresponding ConnectionProperty
// is used to convert the string value to the actual value.
func ExtractValues(properties map[string]ConnectionProperty, values map[string]string) (map[string]ConnectionPropertyValue, error) {
	result := make(map[string]ConnectionPropertyValue)
	for _, prop := range properties {
		if prop == nil || prop.Internal() {
			continue
		}
		value, err := extractValue(prop, values)
		if err != nil {
			return nil, err
		}
		if value != nil {
			result[prop.Key()] = value
		}
	}
	return result, nil
}

// SanitizePropertyConversionError avoids echoing parameter values that look like additional
// connection string parameters (such as 'type=CLOUD&credentials_json=SECRET' when '&' is
// mistakenly used instead of ';'), so trailing secrets are not included in validation errors.
func SanitizePropertyConversionError(key, rawValue string, err error) error {
	if err != nil && strings.ContainsAny(rawValue, "=&?") {
		return status.Errorf(codes.InvalidArgument, "invalid value for connection property %q", key)
	}
	return err
}

func extractValue(prop ConnectionProperty, values map[string]string) (ConnectionPropertyValue, error) {
	strVal, ok := values[prop.Key()]
	if !ok {
		strVal, ok = values[strings.Replace(prop.Key(), "_", "", -1)]
		if !ok {
			// No value found.
			return nil, nil
		}
	}
	if prop.ReadOnly() {
		return nil, readOnlyPropertyErr(prop.Key())
	}
	val, err := prop.Convert(strVal)
	if err != nil {
		return nil, SanitizePropertyConversionError(prop.Key(), strVal, err)
	}
	return prop.CreateInitialValue(val)
}

// NewConnectionState creates a new ConnectionState instance with the given initial values.
// The Type must be either TypeTransactional or TypeNonTransactional.
func NewConnectionState(connectionStateType Type, properties map[string]ConnectionProperty, initialValues map[string]ConnectionPropertyValue) (*ConnectionState, error) {
	if connectionStateType == TypeDefault {
		return nil, status.Error(codes.InvalidArgument, "connection state type cannot be TypeDefault")
	}
	state := &ConnectionState{
		connectionStateType:       connectionStateType,
		inErrorTxBehavior:         InErrorTxBehaviorAllowCommands,
		txState:                   TransactionStateIdle,
		properties:                make(map[string]ConnectionPropertyValue),
		transactionProperties:     nil,
		localProperties:           nil,
		statementScopedProperties: nil,
	}
	for key, value := range initialValues {
		if value != nil {
			state.properties[key] = value.Copy()
		}
	}
	for key, value := range properties {
		if value == nil {
			continue
		}
		if _, ok := state.properties[key]; !ok {
			state.properties[key] = value.CreateDefaultValue()
		}
	}
	return state, nil
}

func toKey(extension, name string) (key string) {
	if extension == "" {
		key = strings.ToLower(name)
	} else {
		key = strings.ToLower(extension) + "." + strings.ToLower(name)
	}
	return
}

func (cs *ConnectionState) GetValue(extension, name string) (any, bool, error) {
	if cs == nil {
		return nil, false, errNilConnectionState
	}
	prop, err := cs.FindProperty(extension, name)
	if err != nil {
		return nil, false, err
	}
	return prop.GetValue(cs)
}

func (cs *ConnectionState) SetValue(extension, name, value string, context Context) error {
	if cs == nil {
		return errNilConnectionState
	}
	return cs.setValue(extension, name, value, context, valueTypeSession)
}

func (cs *ConnectionState) SetLocalValue(extension, name, value string, isSetTransaction bool) error {
	if cs == nil {
		return errNilConnectionState
	}
	if isSetTransaction && !cs.inTransaction {
		return status.Error(codes.FailedPrecondition, "SET TRANSACTION can only be used in transaction blocks")
	}
	return cs.setValue(extension, name, value, ContextUser, valueTypeLocal)
}

func (cs *ConnectionState) SetStatementScopedValue(extension, name, value string) error {
	if cs == nil {
		return errNilConnectionState
	}
	return cs.setValue(extension, name, value, ContextUser, valueTypeStatementScoped)
}

type valueType int

const (
	valueTypeSession = valueType(iota)
	valueTypeLocal
	valueTypeStatementScoped
)

var errInvalidValueType = status.Error(codes.InvalidArgument, "invalid value type")

func (cs *ConnectionState) setValue(extension, name, value string, context Context, valueType valueType) error {
	prop, err := cs.FindProperty(extension, name)
	if err != nil {
		return err
	}
	if context >= ContextUser && prop.IsSensitive() {
		return errCannotSetSensitiveProperty(prop.Key())
	}
	if extension == "" {
		if a, ok := cs.aliases[strings.ToLower(name)]; ok {
			if a.readOnly {
				return status.Errorf(codes.InvalidArgument, "variable %q is read-only", name)
			}
		}
	}
	if prop.ReadOnly() {
		return readOnlyPropertyErr(prop.Key())
	}
	// The special value null (or NULL) is used to set a connection property to the null value of the property (the
	// property's default value).
	// This is different from RESET, which will set the connection property to the value that it had when the
	// connection was created.
	if strings.EqualFold(strings.TrimSpace(value), "null") {
		switch valueType {
		case valueTypeSession:
			return prop.SetDefaultValue(cs, context)
		case valueTypeLocal:
			return prop.SetLocalDefaultValue(cs)
		case valueTypeStatementScoped:
			return prop.SetStatementScopedDefaultValue(cs)
		default:
			return errInvalidValueType
		}
	}

	// The special value default (or DEFAULT) is used to reset a connection property to its original value.
	if strings.EqualFold(strings.TrimSpace(value), "default") {
		switch valueType {
		case valueTypeSession:
			return prop.ResetValue(cs, context)
		case valueTypeLocal:
			return prop.ResetLocalValue(cs)
		case valueTypeStatementScoped:
			return prop.ResetStatementScopedValue(cs)
		default:
			return errInvalidValueType
		}
	}
	convertedValue, err := prop.Convert(value)
	if err != nil {
		return err
	}
	switch valueType {
	case valueTypeSession:
		return prop.SetUntypedValue(cs, convertedValue, context)
	case valueTypeLocal:
		return prop.SetLocalUntypedValue(cs, convertedValue)
	case valueTypeStatementScoped:
		return prop.SetStatementScopedUntypedValue(cs, convertedValue)
	default:
		return errInvalidValueType
	}

}

// FindProperty returns the ConnectionProperty for the given extension and name.
// It resolves any aliases defined on the connection state.
func (cs *ConnectionState) FindProperty(extension, name string) (ConnectionProperty, error) {
	if cs == nil {
		return nil, errNilConnectionState
	}
	if extension == "" {
		if a, ok := cs.aliases[strings.ToLower(name)]; ok {
			name = a.target
		}
	}
	key := toKey(extension, name)
	if existingValue := cs.findExistingPropertyValue(key); existingValue != nil {
		if prop := existingValue.ConnectionProperty(); !prop.Internal() {
			return prop, nil
		}
		return nil, unknownPropertyErr(key)
	}
	if extension != "" {
		return &TypedConnectionProperty[string]{
			key:       key,
			extension: extension,
			name:      name,
			context:   ContextUser,
			converter: ConvertString,
		}, nil
	}
	return nil, unknownPropertyErr(key)
}

func (cs *ConnectionState) findExistingPropertyValue(key string) ConnectionPropertyValue {
	return cs.findPropertyValueInLayers(key, true)
}

func (cs *ConnectionState) findPropertyValueInLayers(key string, includeStatementScope bool) ConnectionPropertyValue {
	if includeStatementScope {
		if val, ok := cs.statementScopedProperties[key]; ok {
			return val
		}
	}
	if val, ok := cs.localProperties[key]; ok {
		return val
	}
	return cs.sessionValue(key)
}

// sessionValue returns the value of the property for the session. It skips the values that
// only apply to the current statement or the current transaction.
func (cs *ConnectionState) sessionValue(key string) ConnectionPropertyValue {
	if val, ok := cs.transactionProperties[key]; ok {
		return val
	}
	if val, ok := cs.properties[key]; ok {
		return val
	}
	return nil
}

// InTransaction returns true if the connection is currently in a transaction block.
func (cs *ConnectionState) InTransaction() bool {
	if cs == nil {
		return false
	}
	return cs.inTransaction
}

// TransactionState returns the current PostgreSQL readiness transaction state ('I', 'T', 'E').
func (cs *ConnectionState) TransactionState() TransactionState {
	if cs == nil {
		return TransactionStateIdle
	}
	return cs.txState
}

// InErrorTxBehavior returns the connection's behavior when a transaction fails.
func (cs *ConnectionState) InErrorTxBehavior() InErrorTxBehavior {
	if cs == nil {
		return InErrorTxBehaviorDefault
	}
	return cs.inErrorTxBehavior
}

// SetInErrorTxBehavior sets the connection's behavior when a transaction fails.
func (cs *ConnectionState) SetInErrorTxBehavior(behavior InErrorTxBehavior) {
	if cs == nil {
		return
	}
	cs.inErrorTxBehavior = behavior
}

// SetTransactionFailed transitions the transaction state to Failed ('E') if currently in a transaction.
func (cs *ConnectionState) SetTransactionFailed() {
	if cs == nil {
		return
	}
	if cs.inTransaction {
		cs.txState = TransactionStateFailed
	}
}

// SetTransactionActive transitions the transaction state to Transaction ('T') if currently in a transaction.
func (cs *ConnectionState) SetTransactionActive() {
	if cs == nil {
		return
	}
	if cs.inTransaction {
		cs.txState = TransactionStateTransaction
	}
}

// CheckInErrorTxState verifies whether the connection is in a Failed ('E') transaction state.
// If InErrorTxBehaviorEnforceInErrorState is enabled and the state is 'E', commands other than
// COMMIT or ROLLBACK are rejected with codes.FailedPrecondition.
func (cs *ConnectionState) CheckInErrorTxState(isCommitOrRollback bool) error {
	if cs == nil {
		return errNilConnectionState
	}
	if cs.inErrorTxBehavior == InErrorTxBehaviorEnforceInErrorState &&
		cs.txState == TransactionStateFailed && !isCommitOrRollback {
		return status.Error(codes.FailedPrecondition, "current transaction is failed, commands ignored until end of transaction block")
	}
	return nil
}

// Begin starts a new transaction for this ConnectionState.
func (cs *ConnectionState) Begin() error {
	if cs == nil {
		return errNilConnectionState
	}
	if cs.inTransaction {
		return status.Error(codes.FailedPrecondition, "connection state is already in transaction")
	}
	cs.inTransaction = true
	cs.txState = TransactionStateTransaction
	return nil
}

// Commit the current ConnectionState.
// This resets all local property values to the value they had before the transaction.
// If the Type is TypeTransactional, then all pending state changes are committed.
// If the Type is TypeNonTransactional, all state changes during the transaction have already been persisted during the
// transaction.
// Statement-scoped values are intentionally preserved across Commit and are cleared only by
// ClearStatementScopedValues or Reset.
func (cs *ConnectionState) Commit() error {
	if cs == nil {
		return errNilConnectionState
	}
	if !cs.inTransaction {
		return status.Error(codes.FailedPrecondition, "connection state is not in a transaction")
	}
	cs.inTransaction = false
	cs.txState = TransactionStateIdle
	if cs.transactionProperties != nil {
		if cs.properties == nil {
			cs.properties = make(map[string]ConnectionPropertyValue)
		}
		for key, value := range cs.transactionProperties {
			if value.isRemoved() {
				delete(cs.properties, key)
			} else {
				cs.properties[key] = value
			}
		}
	}
	cs.transactionProperties = nil
	cs.localProperties = nil
	for key, value := range cs.properties {
		if value.isRemoved() {
			delete(cs.properties, key)
		}
	}
	return nil
}

// Rollback the current transactional state.
// This resets all local property values to the value they had before the transaction.
// If the Type is TypeTransactional, then all pending state changes are rolled back.
// If the Type is TypeNonTransactional, all state changes during the transaction have already been persisted during the
// transaction.
// Statement-scoped values are intentionally preserved across Rollback and are cleared only by
// ClearStatementScopedValues or Reset.
func (cs *ConnectionState) Rollback() error {
	if cs == nil {
		return errNilConnectionState
	}
	if !cs.inTransaction {
		return status.Error(codes.FailedPrecondition, "connection state is not in a transaction")
	}
	cs.inTransaction = false
	cs.txState = TransactionStateIdle
	cs.transactionProperties = nil
	cs.localProperties = nil
	return nil
}

// ClearStatementScopedValues clears all values that have been set for the current statement.
// This function must be called after the execution of a statement that set statement values has finished.
func (cs *ConnectionState) ClearStatementScopedValues() {
	if cs == nil {
		return
	}
	cs.statementScopedProperties = nil
}

// HasStatementScopedValue reports whether an active, policy-permitted statement-scoped value is currently set for prop.
func (cs *ConnectionState) HasStatementScopedValue(prop ConnectionProperty) bool {
	if cs == nil || prop == nil {
		return false
	}
	key := prop.Key()
	if key == "" || !cs.allowsStatementScope(prop) {
		return false
	}
	_, ok := cs.statementScopedProperties[key]
	return ok
}

func (cs *ConnectionState) allowsStatementScope(property ConnectionProperty) bool {
	switch property.StatementScopePolicy() {
	case StatementScopeIgnored:
		return false
	case StatementScopeAutocommitOnly:
		return !cs.inTransaction
	default:
		return true
	}
}

// PushStatementScopedValues starts a nested statement-scoped frame so an inner execution step can
// run without leaking overrides into, or inheriting unrelated overrides from, the enclosing call.
// Use inherit=false when the inner step has its own independent options (for example, running or
// starting a DML batch with the options supplied to START BATCH DML instead of the statement that
// triggered the batch flush). Use inherit=true when the inner step should keep the enclosing call's
// options while temporarily adding overrides for itself (for example, enabling auto-partition mode
// while executing RUN PARTITIONED QUERY inside a multi-statement query).
//
// When inherit is false, statementScopedProperties is replaced with nil (an empty frame). When
// inherit is true, it is replaced with a copy of the map and its property value wrappers via
// copyPropertyMap. The returned restore function is idempotent and reverts
// statementScopedProperties to its prior frame; nested restores must be called in
// last-in-first-out order (for example, via defer).
func (cs *ConnectionState) PushStatementScopedValues(inherit bool) func() {
	if cs == nil {
		return func() {}
	}
	prev := cs.statementScopedProperties
	if inherit {
		cs.statementScopedProperties = copyPropertyMap(prev)
	} else {
		cs.statementScopedProperties = nil
	}
	restored := false
	return func() {
		if restored {
			return
		}
		restored = true
		cs.statementScopedProperties = prev
	}
}

// Snapshot returns a copy of ConnectionState with its active
// property maps isolated from subsequent connection mutations.
// This is used by consumers (such as driver.Rows) that outlive a single statement's execution.
func (cs *ConnectionState) Snapshot() *ConnectionState {
	if cs == nil {
		return nil
	}
	snapshot := *cs
	snapshot.statementScopedProperties = copyPropertyMap(cs.statementScopedProperties)
	snapshot.localProperties = copyPropertyMap(cs.localProperties)
	snapshot.transactionProperties = copyPropertyMap(cs.transactionProperties)
	snapshot.properties = copyPropertyMap(cs.properties)
	snapshot.aliases = copyAliases(cs.aliases)
	return &snapshot
}

func copyPropertyMap(source map[string]ConnectionPropertyValue) map[string]ConnectionPropertyValue {
	if len(source) == 0 {
		return nil
	}
	target := make(map[string]ConnectionPropertyValue, len(source))
	for key, value := range source {
		if value != nil {
			target[key] = value.Copy()
		}
	}
	return target
}

func copyAliases(source map[string]alias) map[string]alias {
	if len(source) == 0 {
		return nil
	}
	target := make(map[string]alias, len(source))
	for key, value := range source {
		target[key] = value
	}
	return target
}

// Reset the state to the initial values. Only the properties with a Context equal to or higher
// than the given Context will be reset. E.g. if the given Context is ContextUser, then properties
// with ContextStartup will not be reset.
func (cs *ConnectionState) Reset(context Context) error {
	if cs == nil {
		return errNilConnectionState
	}
	cs.inTransaction = false
	cs.txState = TransactionStateIdle
	cs.transactionProperties = nil
	cs.localProperties = nil
	cs.statementScopedProperties = nil
	for _, value := range cs.properties {
		if value.ConnectionProperty().Context() >= context {
			if value.RemoveAtReset() {
				delete(cs.properties, value.ConnectionProperty().Key())
			} else {
				if err := value.ResetValue(context); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (cs *ConnectionState) value(property ConnectionProperty, returnErrForUnknownProperty bool) (ConnectionPropertyValue, error) {
	if val := cs.findPropertyValueInLayers(property.Key(), cs.allowsStatementScope(property)); val != nil {
		return valOrError(property, returnErrForUnknownProperty, val)
	}
	if returnErrForUnknownProperty {
		return nil, unknownPropertyErr(property.Key())
	}
	return nil, nil
}

func valOrError(property ConnectionProperty, returnErrForUnknownProperty bool, val ConnectionPropertyValue) (ConnectionPropertyValue, error) {
	if returnErrForUnknownProperty && val.isRemoved() {
		return nil, unknownPropertyErr(property.Key())
	}
	return val, nil
}
