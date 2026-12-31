# Solution: Lab 03 (predict the compatibility result)

> The module was written **without** a running Schema Registry. This table was computed with the registry's own Avro compatibility code (`AvroSchema.isBackwardCompatible` from the 7.6.0 client library), for the same schemas and history that `CompatMatrix` sends, and with the transitive modes checked against v1 **and** v2. `CompatMatrix` against a real registry should print the same table. If it does not, tell the course owner.

## The matrix

```text
change (against v2; v1 also counts for _TRANSITIVE) BACK      FWD       FULL      BACK_TRANS FWD_TRANS FULL_TRANS
C1  add currency (string) WITH default         ok        ok        ok        ok        ok        ok
C2  add currency (string) WITHOUT default      FAIL      ok        FAIL      FAIL      ok        FAIL
C3  add notes as [null,string], default null   ok        ok        ok        ok        ok        ok
C4  remove amount (it has no default)          ok        FAIL      FAIL      ok        FAIL      FAIL
C5  remove channel (it has a default)          ok        ok        ok        ok        ok        ok
C6  quantity: int -> long                      ok        FAIL      FAIL      ok        FAIL      FAIL
C7  amount: double -> float                    FAIL      ok        FAIL      FAIL      ok        FAIL
C8  rename orderId -> id (no alias)            FAIL      FAIL      FAIL      FAIL      FAIL      FAIL
C9  add enum symbol CANCELLED                  ok        FAIL      FAIL      ok        FAIL      FAIL
C10 reorder the fields                         ok        ok        ok        ok        ok        ok
C11 add coupon back as int, default 0          ok        ok        ok        FAIL      FAIL      FAIL
```
(The column headers in the tool's output are shortened to `BACK`, `FWD`, `FULL`, `BACK_TRANS`, ...) Under `NONE` every row is `ok`.

How to score: 60 or more of the 66 cells: you have the rules. Fewer than 50: reread theory section 4, especially the paragraph that starts with "Why".

## The reasons (Part C)

1. **C1, C2, C3:** the difference is the **default**. A new field with a default (C1) or an optional union with a `null` default (C3) is safe both ways. Without a default (C2), `BACKWARD` rejects it, because the new reader finds no value in old data (`READER_FIELD_MISSING_DEFAULT_VALUE`, field `currency`). `FORWARD` accepts it: the old reader ignores a field it does not know. `BACKWARD` and `FORWARD` tell them apart (so do `FULL`, which fails if either fails).
2. **C4, C5:** C5 removes a field that **has a default**, C4 one that has none. `FORWARD` notices it: the old reader (v2) still needs `amount`, the new data lacks it, and there is no default (`READER_FIELD_MISSING_DEFAULT_VALUE`, field `amount`). For `channel` the old reader falls back on `"web"`. `BACKWARD` accepts both, since a new reader just ignores a field that only the writer has.
3. **C6, C7:** types can only be promoted **from the writer's type to the reader's**. `BACKWARD` makes the new schema the reader, so widening (`int` to `long`) is allowed, and narrowing (`double` to `float`) fails with `TYPE_MISMATCH` (reader FLOAT, writer DOUBLE). `FORWARD` makes the old schema the reader, so it is the other way round: widening fails (reader INT, writer LONG) and narrowing passes.
4. **C9 and C4:** with `BACKWARD` the reader (new) knows all the old symbols, so adding one is fine. With `FORWARD` the old reader meets a symbol it has never heard of: `MISSING_ENUM_SYMBOLS` (`CANCELLED`). The enum should have a **`default`** symbol in the **old** schema from the start, for example `"default": "UNKNOWN"`. Then an old reader maps an unknown symbol to `UNKNOWN` and `FORWARD` passes (this was checked: with the default in the old schema, the change is accepted; a default only in the new schema does not help, because the reader is the old one). The default has to be there **before** the symbols are added.
5. Avro binary has no names, but the data is decoded with the **writer's** schema, in the writer's order, and then **resolved by field name** to the reader's schema. The order in the reader's schema has no effect.
6. **C11:** the problem is **v1**. In v1 `coupon` is a `string`. v2 removed it, so against the latest version (v2) the new `int coupon` has nothing to conflict with. But data written with v1 contains a string `coupon`, and a reader that expects an `int` cannot read it (`TYPE_MISMATCH`, reader INT, writer STRING), and in the other direction a v1 reader cannot read an int. Only the `_TRANSITIVE` modes look at v1. This is the situation where a replay of a topic from offset 0 fails.
7. `FULL` accepts C1, C3, C5, C10 and C11. They are the changes that do not make **either** side need something the other lacks: adding or removing **optional** fields (fields with a default), and reordering. Everything else (a required field, a type change, an enum change, a rename) fails at least one direction.

## Part D
1. `FORWARD`: the old consumers must still read the new data, and adding fields is allowed. (Add `_TRANSITIVE` if consumers can be several versions behind.)
2. `BACKWARD_TRANSITIVE`: the new consumer must read data written with **every** earlier schema, and a non-transitive check only looks at the latest version.
3. `FULL` (and `FULL_TRANSITIVE` if old data stays around or is replayed). With both directions checked, nobody has to wait for anybody.
4. `NONE` is acceptable only here, since nobody else's reader exists. It is still safer to stay on `BACKWARD`: a "one-off" topic tends to live on.
