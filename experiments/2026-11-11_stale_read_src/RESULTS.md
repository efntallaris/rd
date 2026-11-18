# Overnight validation — final build (4 fixes)

Started 2026-11-12T05:17:22Z. Arms run in order; each table lands as it finishes.

## 3-replica crash suite  (05:17:42)

```
HEALTHY  PASS  lin=200 viol=0
S1  PASS  lin=200 viol=0
S2  PASS  lin=200 viol=0
S5  PASS  lin=200 viol=0
S9  PASS  lin=200 viol=0
S10  PASS  lin=200 viol=0
S11  PASS  lin=200 viol=0
S12  PASS  lin=200 viol=0
```

## 5-replica crash suite  (06:00:52)

```
HEALTHY  PASS  lin=200 viol=0
S1  PASS  lin=200 viol=0
S2  PASS  lin=200 viol=0
S5  PASS  lin=200 viol=0
S9  PASS  lin=200 viol=0
S10  PASS  lin=200 viol=0
S11  PASS  lin=200 viol=0
S12  PASS  lin=200 viol=0
```

## 3-replica HEALTHY x4  (06:45:03)

```
HEALTHY  PASS  lin=200 viol=0
HEALTHY  PASS  lin=200 viol=0
HEALTHY  PASS  lin=200 viol=0
HEALTHY  PASS  lin=200 viol=0
```

## 5-replica HEALTHY x4  (07:07:22)

```
HEALTHY  PASS  lin=200 viol=0
HEALTHY  PASS  lin=200 viol=0
HEALTHY  PASS  lin=200 viol=0
HEALTHY  PASS  lin=200 viol=0
```

Finished 2026-11-12T07:29:11Z.

# Re-validation after removing the debug counters (07:31:51)

The counters changed no decision, so these must match the tables above.

## 5-replica crash suite (counters removed)  (07:32:11)

```
HEALTHY  PASS  lin=200 viol=0
S1  PASS  lin=200 viol=0
S2  PASS  lin=200 viol=0
S5  PASS  lin=200 viol=0
S9  PASS  lin=200 viol=0
S10  PASS  lin=200 viol=0
S11  PASS  lin=200 viol=0
S12  PASS  lin=200 viol=0
```

## 3-replica crash suite (counters removed)  (08:20:34)

```
HEALTHY  PASS  lin=200 viol=0
S1  PASS  lin=200 viol=0
S2  PASS  lin=200 viol=0
S5  PASS  lin=200 viol=0
S9  PASS  lin=200 viol=0
S10  PASS  lin=200 viol=0
S11  PASS  lin=200 viol=0
S12  PASS  lin=200 viol=0
```

Re-validation finished 2026-11-12T09:03:22Z.
