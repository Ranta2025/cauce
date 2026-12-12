import 'package:cauce/cauce.dart';
import 'package:test/test.dart';

// These two literals are the contract shared with the Go and TypeScript sides
// (op_test.go TestWireFormatIsGolden, sdk/ts/test/op.test.ts). They are written out by hand on
// purpose: if any encoder changes a key or its order, the three tests disagree and the drift is
// loud instead of silent.
const goldenOp =
    '{"op_id":"op-1","replica_id":"replica-a","kind":"set","entity_type":"client","entity_id":"c-1","fields":{"phone":"555-1234"},"hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"}}';

const goldenStoredOp =
    '{"op_id":"op-1","replica_id":"replica-a","kind":"set","entity_type":"client","entity_id":"c-1","fields":{"phone":"555-1234"},"hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"},"tenant_id":"salon-1","seq":7}';

const defaultHlc = HlcTimestamp(wall: 1765000000000, counter: 3, replicaId: 'replica-a');

// opWith builds an operation from the golden one, so each rejection case changes exactly the field
// it is about.
Op opWith({
  String opId = 'op-1',
  String replicaId = 'replica-a',
  OpKind kind = OpKind.set,
  String entityType = 'client',
  String entityId = 'c-1',
  Map<String, Object?>? fields = const {'phone': '555-1234'},
  HlcTimestamp hlc = defaultHlc,
}) =>
    Op(
      opId: opId,
      replicaId: replicaId,
      kind: kind,
      entityType: entityType,
      entityId: entityId,
      fields: fields,
      hlc: hlc,
    );

final expectedOp = opWith();
final expectedStoredOp = StoredOp.fromOp(expectedOp, tenantId: 'salon-1', seq: 7);

void expectSameOp(Op actual, Op expected) {
  expect(actual.opId, expected.opId);
  expect(actual.replicaId, expected.replicaId);
  expect(actual.kind, expected.kind);
  expect(actual.entityType, expected.entityType);
  expect(actual.entityId, expected.entityId);
  expect(actual.fields, expected.fields);
  expect(actual.hlc.wall, expected.hlc.wall);
  expect(actual.hlc.counter, expected.hlc.counter);
  expect(actual.hlc.replicaId, expected.hlc.replicaId);
}

void main() {
  group('decode', () {
    test('decodeOp reads the golden operation', () {
      expectSameOp(decodeOp(goldenOp), expectedOp);
    });

    test('decodeStoredOp reads the golden stored operation', () {
      final decoded = decodeStoredOp(goldenStoredOp);

      expectSameOp(decoded, expectedOp);
      expect(decoded.tenantId, 'salon-1');
      expect(decoded.seq, 7);
    });
  });

  group('encode', () {
    test('encodeOp reproduces the golden bytes', () {
      expect(encodeOp(expectedOp), goldenOp);
    });

    test('encodeStoredOp reproduces the golden stored bytes', () {
      expect(encodeStoredOp(expectedStoredOp), goldenStoredOp);
    });

    test('an operation survives the wire round trip byte for byte', () {
      expect(encodeOp(decodeOp(goldenOp)), goldenOp);
    });

    test('a stored operation survives the wire round trip byte for byte', () {
      expect(encodeStoredOp(decodeStoredOp(goldenStoredOp)), goldenStoredOp);
    });

    test('field keys are sorted, as the Go encoder sorts map keys', () {
      final op = opWith(fields: {'phone': '555-1234', 'notes': 'vip', 'address': '9 de julio'});

      expect(
        encodeOp(op),
        '{"op_id":"op-1","replica_id":"replica-a","kind":"set","entity_type":"client","entity_id":"c-1","fields":{"address":"9 de julio","notes":"vip","phone":"555-1234"},"hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"}}',
      );
    });

    test('a delete carries no fields on the wire', () {
      final op = opWith(kind: OpKind.delete, entityId: 'c-2', fields: null);

      final encoded = encodeOp(op);

      expect(
        encoded,
        '{"op_id":"op-1","replica_id":"replica-a","kind":"delete","entity_type":"client","entity_id":"c-2","hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"}}',
      );
      expect(decodeOp(encoded).fields, isNull);
    });
  });

  group('validateOp', () {
    test('the golden operation validates', () {
      expect(() => validateOp(expectedOp), returnsNormally);
    });

    test('a delete without fields validates', () {
      expect(
        () => validateOp(opWith(kind: OpKind.delete, fields: null)),
        returnsNormally,
      );
    });

    // The Go side rejects each of these with the message quoted here (op.go Op.Validate and
    // Kind.Validate). Keeping the same text means a client can show the server's reason as is.
    final rejected = <({String name, Op op, String message})>[
      (name: 'no op id', op: opWith(opId: ''), message: 'cauce: operation without op_id'),
      (
        name: 'no replica',
        op: opWith(replicaId: ''),
        message: 'cauce: operation without replica_id',
      ),
      (
        name: 'no entity type',
        op: opWith(entityType: ''),
        message: 'cauce: operation without entity_type',
      ),
      (
        name: 'no entity id',
        op: opWith(entityId: ''),
        message: 'cauce: operation without entity_id',
      ),
      (
        name: 'no hlc',
        op: opWith(hlc: const HlcTimestamp(wall: 0, counter: 0, replicaId: '')),
        message: 'cauce: operation without a hybrid logical clock',
      ),
      (name: 'set without fields', op: opWith(fields: null), message: 'cauce: set without fields'),
      (
        name: 'create without fields',
        op: opWith(kind: OpKind.create, fields: const {}),
        message: 'cauce: create without fields',
      ),
      (
        name: 'delete with fields',
        op: opWith(kind: OpKind.delete, fields: const {'phone': 'x'}),
        message: 'cauce: delete carries no fields',
      ),
    ];

    for (final rejection in rejected) {
      test('rejects ${rejection.name}', () {
        expect(
          () => validateOp(rejection.op),
          throwsA(isA<OpValidationException>()
              .having((e) => e.message, 'message', rejection.message)),
        );
      });
    }

    test('rejects a kind this version does not understand', () {
      // Decoded instead of built by hand: an unknown kind is exactly what the wire can carry, and
      // the decoder must not hide it, so validation is what reports it.
      final unknownKind = decodeOp(
        '{"op_id":"op-1","replica_id":"replica-a","kind":"upsert","entity_type":"client","entity_id":"c-1","fields":{"phone":"555-1234"},"hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"}}',
      );
      expect(unknownKind.kind, OpKind.fromWire('upsert'));

      expect(
        () => validateOp(unknownKind),
        throwsA(isA<OpValidationException>()
            .having((e) => e.message, 'message', 'cauce: unknown operation kind: "upsert"')),
      );
    });
  });
}
