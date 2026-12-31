# Lab 03 (Level 3): predict the compatibility result, then check it

**Scenario:** a schema review. A team lists eleven changes to the `Order` schema, and you must say which ones the registry will accept under each compatibility mode, before anyone runs anything.

**Goal:** predict 11 changes x 6 modes (66 answers) from the rules alone, then check your table against the registry and explain every difference.
**Needs:** the environment. **Rule:** this lab only calls the registry. No topic is needed.

```powershell
$sr = 'http://localhost:8081'
cd confluent/cert-training/java
mvn -q compile dependency:build-classpath "-Dmdep.outputFile=cp.txt"
$cp = "target/classes;" + (Get-Content cp.txt)
```

## Part A (Level 3): the history and the changes

Subject history (record `training.Order`). Both versions are already accepted:

| Version | Fields |
|---|---|
| v1 | `orderId` string, `quantity` int, `amount` double, `status` enum `Status{NEW, PAID, SHIPPED}`, `channel` string **default `"web"`**, `coupon` string **default `""`** |
| v2 (latest) | the same as v1 **without `coupon`** |

Candidates for **v3**, each a change to **v2**:

| # | Change |
|---|---|
| C1 | add `currency` (string) **with** default `"EUR"` |
| C2 | add `currency` (string) **without** a default |
| C3 | add `notes` as `["null","string"]` with default `null` |
| C4 | remove `amount` (no default) |
| C5 | remove `channel` (it has a default) |
| C6 | `quantity`: `int` to `long` |
| C7 | `amount`: `double` to `float` |
| C8 | rename `orderId` to `id` (no alias) |
| C9 | add the enum symbol `CANCELLED` (the enum has no default symbol) |
| C10 | reorder the fields |
| C11 | add `coupon` back, as an `int` with default `0` |

Write down your prediction in a table like this one (`ok` or `FAIL`) **before** you run anything. `_T` means transitive: the candidate is checked against v1 **and** v2.

| | BACKWARD | FORWARD | FULL | BACKWARD_T | FORWARD_T | FULL_T |
|---|---|---|---|---|---|---|
| C1 | | | | | | |
| ... | | | | | | |
| C11 | | | | | | |

## Part B (Level 3): check it

[`CompatMatrix.java`](../java/src/main/java/training/module02/CompatMatrix.java) creates one subject per mode (`compat-matrix-<mode>`), registers v1 and v2, sets the mode, and asks the registry about each candidate. Nothing but v1 and v2 is ever registered.

```powershell
java -cp $cp training.module02.CompatMatrix
```

Count how many of the 66 cells you got right, and circle the rows with the most mistakes.

## Part C (Level 3): the reasons

Run it again with the registry's reasons and read the lines for the cells you got wrong.

```powershell
java -cp $cp training.module02.CompatMatrix verbose
```

**Questions C**
1. C1, C2 and C3 all add a field. Why do they get different answers? Which two modes tell them apart?
2. C4 and C5 both remove a field. What is the single difference, and which mode notices it?
3. C6 and C7 are opposites and give opposite answers. State the rule with the words "reader" and "writer".
4. C9 and C4 give the same pattern of answers. Why? What should the enum have had from the start, so that adding a symbol later would pass under `FORWARD`? (Look at the Avro `default` for enums.)
5. C10 changes the order of the fields and nothing else. Why is it safe, given that Avro binary has no field names?
6. C11 is accepted by `BACKWARD`, `FORWARD` and `FULL` and rejected by their transitive versions. Which version is the problem, and why does the non-transitive check miss it?
7. Which candidates does `FULL` accept? What do they have in common?

## Part D (Level 3): choose the mode

For each situation, choose one mode and say why:

1. Consumers are upgraded only every few weeks, but producers deploy daily and may add fields freely.
2. A new consumer must be able to replay the topic from offset 0, through every schema version it ever had.
3. Producer and consumer teams deploy independently, in any order, and neither may break the other.
4. A topic is used for a one-off migration, and you are the only reader and writer.

Solution: [`solutions/lab-03.md`](./solutions/lab-03.md).

## Clean up
```powershell
foreach ($m in 'backward','forward','full','backward-transitive','forward-transitive','full-transitive') {
    $s = "compat-matrix-$m"
    Invoke-RestMethod -Method Delete "$sr/subjects/$s" | Out-Null
    Invoke-RestMethod -Method Delete "$sr/subjects/${s}?permanent=true" | Out-Null
    Invoke-RestMethod -Method Delete "$sr/config/$s" | Out-Null
}
```

## Check yourself
You can predict whether a change is accepted by asking "who is the reader and what does it need that the data may not have", and you know when to use a transitive mode.
