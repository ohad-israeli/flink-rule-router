#!/usr/bin/env python3
"""Generates ~3,000 rules across ~300 customers (avg 10/customer, range 3-20 -
matching the real system's 3-20 rules/customer shape) for the broadcast-state
scale test. Each customer gets exactly one "live" rule (region == us-east,
guaranteed to match a us-east test event) plus N-1 "decoy" rules that never
match anything (region == zz-decoy-region) - real broadcast-state volume,
without ambiguous multi-match verification.

Writes:
  /tmp/scale_rules.jsonl        - one RuleUpdate UPSERT JSON per line, ready
                                   to pipe into kafka-console-producer/kcat
  /tmp/scale_customers.json     - {customer_id: live_rule_id} for every customer
"""
import json
import random

random.seed(42)

N_CUSTOMERS = 300
rules = []
customers = {}

for i in range(1, N_CUSTOMERS + 1):
    customer_id = f"scale-cust-{i}"
    rule_count = random.randint(3, 20)
    live_rule_id = f"{customer_id}-live"
    customers[customer_id] = live_rule_id

    rules.append({
        "action": "UPSERT",
        "customerId": customer_id,
        "ruleId": live_rule_id,
        "expression": {"type": "LEAF", "field": "region", "op": "EQ", "value": "us-east"},
    })
    for d in range(1, rule_count):
        rules.append({
            "action": "UPSERT",
            "customerId": customer_id,
            "ruleId": f"{customer_id}-decoy-{d}",
            "expression": {"type": "LEAF", "field": "region", "op": "EQ", "value": "zz-decoy-region"},
        })

with open("/tmp/scale_rules.jsonl", "w") as f:
    for r in rules:
        f.write(json.dumps(r) + "\n")

with open("/tmp/scale_customers.json", "w") as f:
    json.dump(customers, f, indent=2)

print(f"{len(rules)} rules across {N_CUSTOMERS} customers written to /tmp/scale_rules.jsonl")
print(f"avg {len(rules)/N_CUSTOMERS:.1f} rules/customer")
