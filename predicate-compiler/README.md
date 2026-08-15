# predicate-compiler

Stand-in for the customer-facing rule-authoring UI/API (out of scope for this
project) - compiles a SQL-like WHERE-clause string into the `RuleExpression`
JSON tree `flink-app` consumes, wraps it in a `RuleUpdate`, and publishes to
`filter-control`.

Builds and tests clean: 14/14 (`mvn test`), including a genuine
cross-validation against `flink-app`'s own runtime classes (see below) - not
just this module's own tests of its own code.

## Why two independent copies of the same model classes

`flink-app` and this module each have their own copy of the `RuleExpression`
tree (`AND`/`OR`/`NOT`/`LEAF`, `ConditionOp`). That's deliberate, not
duplication by accident: the real contract between a producer
(predicate-compiler) and a consumer (flink-app) is the **JSON shape**, not
shared Java source - that's normal for independently-deployed components.
Refactoring both into a shared Maven module was considered and rejected for
now, to avoid touching flink-app's already-tested, already-load-tested code
for a purely organizational change.

The risk of two copies drifting is real, so it's covered by
`CrossValidationWithFlinkAppTest`: it compiles a WHERE-clause here,
serializes it with this module's Jackson setup, then **deserializes and
evaluates it with flink-app's actual `RuleUpdateDeserializationSchema` and
`RuleExpression.test()`** - installed from `../flink-app` via `mvn install`,
not duplicated. If the two copies ever diverge, this test is what catches it.

## Grammar supported

Deliberately covers exactly what the two real KQL rules this was built
against need - not a general SQL grammar:

```
expr      := orExpr
orExpr    := andExpr (OR andExpr)*
andExpr   := notExpr (AND notExpr)*
notExpr   := NOT notExpr | primary
primary   := '(' expr ')' | condition
condition := field op value
           | field IN '(' value (',' value)* ')'
           | 'isempty' '(' field ')' | 'isnotempty' '(' field ')'
           | field IS EMPTY | field IS NOT EMPTY
field     := identifier ('.' identifier)*     -- dotted paths, e.g. record.attack_info
op        := '=' | '!=' | '>' | '>=' | '<' | '<='
```

**Not covered** (see the root README "Limitations" for the same
list): regex/`contains`/string functions, joins, anything beyond what's
above. Extend `Tokenizer`/`WhereClauseCompiler` as real rules demand it.

## Build

```bash
cd ../flink-app && mvn install -DskipTests   # required once, for cross-validation
cd ../predicate-compiler && mvn package
# -> target/predicate-compiler.jar
```

## Run

```bash
# print the compiled JSON without publishing
java -jar target/predicate-compiler.jar \
  --customer-id cust-1 --rule-id rule-1 --dry-run \
  --where "action IN ('Drop','Reject') AND isnotempty(orig)"

# publish it for real (self-managed/local Kafka, e.g. blob-notifications' cluster)
java -jar target/predicate-compiler.jar \
  --customer-id cust-1 --rule-id rule-1 \
  --bootstrap-servers localhost:9092 --topic filter-control \
  --where "region = 'us-east'"

# delete a rule
java -jar target/predicate-compiler.jar \
  --customer-id cust-1 --rule-id rule-1 --action DELETE \
  --bootstrap-servers localhost:9092 --topic filter-control
```

### Against real Confluent Cloud

`--security-protocol SASL_SSL` switches to SASL — every other flag stays the
same, and omitting it keeps the plain-Kafka behavior above unchanged (the
default). `--sasl-username`/`--sasl-password` also read from
`CC_API_KEY`/`CC_API_SECRET` env vars, so the cluster API key/secret never
needs to appear in shell history:

```bash
export CC_API_KEY=<cluster api key>
export CC_API_SECRET=<cluster api secret>

java -jar target/predicate-compiler.jar \
  --customer-id cust-1 --rule-id rule-1 \
  --bootstrap-servers pkc-xxxxx.westus2.azure.confluent.cloud:9092 \
  --topic filter-control --security-protocol SASL_SSL \
  --where "region = 'us-east'"
```

Verified against the real deployed job: published a rule this way, and
`filter-route-job-taskmanager-*`'s own logs showed
`Applied UPSERT for customer=... rule=... - now 1 active rule(s)` within
seconds — the real running broadcast state picked it up, not just "the
publish call returned success."
