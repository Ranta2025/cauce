// The wire format defined by the Go types in op.go. Both SDKs move the same JSON value, and the
// same bytes for ordinary text, so the encoding here is written by hand instead of left to
// jsonEncode on the Op object: a key added, renamed or reordered on one side must be a visible
// change on the other, not a silent drift.

import 'dart:convert';

/// OpKind is what an operation does to an entity.
///
/// It carries the wire string instead of being a Dart enum because a body can name a kind this
/// version does not know, and hiding it at decode time would turn a rejection the server and the
/// client can explain into an unexplained crash.
class OpKind {
  /// The value the wire format uses for this kind.
  final String wire;

  const OpKind._(this.wire);

  /// Inserts an entity, and behaves as [set] when the entity already exists.
  static const OpKind create = OpKind._('create');

  /// Writes individual fields, each decided independently.
  static const OpKind set = OpKind._('set');

  /// Writes a tombstone. The fields are kept by the server so a later edit can be classified.
  static const OpKind delete = OpKind._('delete');

  /// fromWire reads a kind without judging it; [validateOp] is what rejects an unknown one.
  static OpKind fromWire(String wire) => switch (wire) {
        'create' => create,
        'set' => set,
        'delete' => delete,
        _ => OpKind._(wire),
      };

  @override
  bool operator ==(Object other) => other is OpKind && other.wire == wire;

  @override
  int get hashCode => wire.hashCode;

  @override
  String toString() => wire;
}

/// HlcTimestamp is the hybrid logical clock: wall milliseconds plus a logical counter.
///
/// The replica id is part of the timestamp so two replicas that produce the same (wall, counter)
/// pair still have a total, deterministic order.
class HlcTimestamp {
  /// Milliseconds since the Unix epoch.
  final int wall;

  /// Logical ticks within the same millisecond.
  final int counter;

  /// The replica that issued the timestamp; it breaks exact ties.
  final String replicaId;

  const HlcTimestamp({required this.wall, required this.counter, required this.replicaId});

  @override
  String toString() => 'HlcTimestamp(wall: $wall, counter: $counter, replicaId: $replicaId)';
}

/// Op is one immutable fact produced by a replica. [opId] is the idempotency key.
class Op {
  final String opId;
  final String replicaId;
  final OpKind kind;
  final String entityType;
  final String entityId;

  /// The fields to write, or null/empty for a delete, which carries none.
  final Map<String, Object?>? fields;
  final HlcTimestamp hlc;

  const Op({
    required this.opId,
    required this.replicaId,
    required this.kind,
    required this.entityType,
    required this.entityId,
    this.fields,
    required this.hlc,
  });
}

/// StoredOp is an operation as the log keeps it: the operation fields, then tenant and sequence.
class StoredOp extends Op {
  /// The tenant the operation is scoped to. Every read and write is confined to one tenant.
  final String tenantId;

  /// The per-tenant monotonic sequence the log assigned. It is the sync cursor.
  final int seq;

  const StoredOp({
    required super.opId,
    required super.replicaId,
    required super.kind,
    required super.entityType,
    required super.entityId,
    super.fields,
    required super.hlc,
    required this.tenantId,
    required this.seq,
  });

  /// fromOp gives an operation the tenant and sequence a pull response carries.
  StoredOp.fromOp(Op op, {required this.tenantId, required this.seq})
      : super(
          opId: op.opId,
          replicaId: op.replicaId,
          kind: op.kind,
          entityType: op.entityType,
          entityId: op.entityId,
          fields: op.fields,
          hlc: op.hlc,
        );
}

/// OpValidationException is a rejected operation.
///
/// It is thrown instead of returned because a rejected operation is a programming or protocol
/// error, not an outcome the caller branches on: a well-formed operation is the precondition for
/// every other call in this SDK. The message is exactly the one [Op] validation produces server
/// side, so the client can show the server's reason as is.
class OpValidationException implements Exception {
  /// The reason, with the same text the Go side returns.
  final String message;

  const OpValidationException(this.message);

  @override
  String toString() => message;
}

/// validateOp rejects an operation that cannot be applied, mirroring Op.Validate in Go with the
/// same messages, so the reason the server would give and the reason the client gives read the
/// same.
void validateOp(Op op) {
  if (op.opId.isEmpty) throw const OpValidationException('cauce: operation without op_id');
  if (op.replicaId.isEmpty) throw const OpValidationException('cauce: operation without replica_id');
  if (op.entityType.isEmpty) {
    throw const OpValidationException('cauce: operation without entity_type');
  }
  if (op.entityId.isEmpty) throw const OpValidationException('cauce: operation without entity_id');

  switch (op.kind.wire) {
    case 'create':
    case 'set':
    case 'delete':
      break;
    default:
      throw OpValidationException(
        'cauce: unknown operation kind: ${jsonEncode(op.kind.wire)}',
      );
  }

  if (op.hlc.replicaId.isEmpty) {
    throw const OpValidationException('cauce: operation without a hybrid logical clock');
  }

  final fields = op.fields;
  if (op.kind == OpKind.delete) {
    if (fields != null && fields.isNotEmpty) {
      throw const OpValidationException('cauce: delete carries no fields');
    }
  } else if (fields == null || fields.isEmpty) {
    throw OpValidationException('cauce: ${op.kind.wire} without fields');
  }
}

/// encodeOp renders an operation as the bytes the Go encoder produces for ordinary text.
///
/// Go escapes <, > and & and this does not, and an object key outside the BMP can sort differently
/// in UTF-16 than in bytes. Those are different bytes for the same JSON value: the server parses
/// the value, never the bytes.
String encodeOp(Op op) => '{${_opParts(op).join(',')}}';

/// decodeOp reads the operation wire format. It parses, it does not judge: use [validateOp] for
/// that.
Op decodeOp(String raw) => opFromJson(jsonDecode(raw));

/// opFromJson reads an operation that is already JSON-decoded, which is the shape a pull response
/// carries. It is the one parser [decodeOp] and the client share, so a stored operation can never
/// be read by a second, different set of rules.
Op opFromJson(Object? json) {
  final map = _objectOf(json);
  final hlc = map['hlc'];
  final clock = hlc is Map ? hlc : const <String, Object?>{};
  return Op(
    opId: _stringOf(map['op_id']),
    replicaId: _stringOf(map['replica_id']),
    kind: OpKind.fromWire(_stringOf(map['kind'])),
    entityType: _stringOf(map['entity_type']),
    entityId: _stringOf(map['entity_id']),
    fields: _fieldsOf(map['fields']),
    // A body without an hlc decodes to the empty clock, as Go leaves the zero Timestamp, so
    // validateOp gets to report it as the one reason it already has.
    hlc: HlcTimestamp(
      wall: _intOf(clock['wall']),
      counter: _intOf(clock['counter']),
      replicaId: _stringOf(clock['replica_id']),
    ),
  );
}

/// encodeStoredOp renders a pulled operation: op fields first, then tenant_id and seq.
String encodeStoredOp(StoredOp op) {
  final parts = <String>[
    ..._opParts(op),
    '"tenant_id":${jsonEncode(op.tenantId)}',
    '"seq":${jsonEncode(op.seq)}',
  ];
  return '{${parts.join(',')}}';
}

/// decodeStoredOp reads what a pull returns: a flat operation plus its tenant and sequence.
StoredOp decodeStoredOp(String raw) => storedOpFromJson(jsonDecode(raw));

/// storedOpFromJson reads a stored operation that is already JSON-decoded.
StoredOp storedOpFromJson(Object? json) {
  final map = _objectOf(json);
  return StoredOp.fromOp(
    opFromJson(map),
    tenantId: _stringOf(map['tenant_id']),
    seq: _intOf(map['seq']),
  );
}

// _opParts is the ordered key/value list both encoders build on, so a stored operation can never
// disagree with the plain one about the operation fields.
List<String> _opParts(Op op) {
  final parts = <String>[
    '"op_id":${jsonEncode(op.opId)}',
    '"replica_id":${jsonEncode(op.replicaId)}',
    '"kind":${jsonEncode(op.kind.wire)}',
    '"entity_type":${jsonEncode(op.entityType)}',
    '"entity_id":${jsonEncode(op.entityId)}',
  ];
  // `fields` is omitted when empty, matching Go's `omitempty`: a delete carries no `fields` key at
  // all instead of `"fields":null`.
  final fields = op.fields;
  if (fields != null && fields.isNotEmpty) {
    parts.add('"fields":${_encodeValue(fields)}');
  }
  parts.add(
    '"hlc":{"wall":${jsonEncode(op.hlc.wall)},'
    '"counter":${jsonEncode(op.hlc.counter)},'
    '"replica_id":${jsonEncode(op.hlc.replicaId)}}',
  );
  return parts;
}

// _encodeValue sorts object keys at every level, because Go marshals maps in sorted key order and
// `fields` is the one place where the SDK does not control the shape of the value.
String _encodeValue(Object? value) {
  if (value is List) {
    return '[${value.map(_encodeValue).join(',')}]';
  }
  if (value is Map) {
    final keys = value.keys.map((key) => key as String).toList()..sort();
    return '{${keys.map((key) => '${jsonEncode(key)}:${_encodeValue(value[key])}').join(',')}}';
  }
  // Anything jsonEncode refuses throws here, rather than putting an operation on the wire that no
  // JSON parser would accept. A value is written as Dart's encoder writes it, so an integral double
  // travels as 10.0 where Go writes 10: same JSON value, different bytes, under the ordinary-text
  // caveat above.
  return jsonEncode(value);
}

// _objectOf keeps the decoder from reading a JSON array or scalar as an operation: Go fails to
// unmarshal one too, and a silent empty operation would surface as a confusing validation reason.
Map<String, Object?> _objectOf(Object? json) {
  if (json is Map<String, Object?>) return json;
  if (json is Map) {
    return <String, Object?>{for (final entry in json.entries) '${entry.key}': entry.value};
  }
  throw const FormatException('cauce: operation is not a JSON object');
}

Map<String, Object?>? _fieldsOf(Object? json) => json is Map ? _objectOf(json) : null;

String _stringOf(Object? value) => value is String ? value : '';

// A JSON number can decode as a double when it carries an exponent. Truncating is the closest
// reading of an integral clock field; a clock is never fractional in the protocol.
int _intOf(Object? value) => value is int ? value : (value is num ? value.toInt() : 0);
