| scenario | correct | fault | no leader (s) | unavail (s) | migration (s) | re-sent slots | re-sent GiB | worst lat (ms) | errors | plan (s) | chain rebuild (s) | path |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| HEALTHY | PASS | - |  | - | 9.12 | 0 | 0.0 | 75.8 | 0 |  |  |  |
| S1 | PASS | KILLED redis3 pid=456364 | sg4 0.56 | 1.89 | 9.90 (+0.78) | 682 | 1.3 | 84.8 | 0 | 0.10 | 0.13 | re-homex2 missing |
| S2 | PASS | KILLED redis0 pid=1198821 | sg1 0.91 | 1.14 | 10.54 (+1.42) | 682 | 1.3 | 58.9 | 0 | 0.00 |  | resume |
| S5 | PASS | KILLED redis0 pid=1213500; KILLED redis3 pid=474205 | sg1 0.84, sg4 0.57 | 1.28 | 11.04 (+1.92) | 682 | 1.3 | 41.7 | 0 | 0.00 | 0.13 | resumex2 missing |
| S8 | PASS | KILLED redis0 pid=1228209 | sg1 0.85 | 1.01 | 10.27 (+1.15) | 682 | 1.3 | 37.7 | 0 | 0.00 |  | hook resume |
| S9 | PASS | KILLED redis0 pid=1242828; KILLED redis4 pid=447521 | sg1 1.07, sg5 0.69 | 1.19 | 11.06 (+1.94) | 682 | 1.3 | 47.0 | 0 | 0.00 | 0.02 | resume |
| S10 | PASS | KILLED redis3 pid=499103 (sg4) | sg4 0.70 | 1.01 | 10.90 (+1.78) | 682 | 1.3 | 20.3 | 0 | 0.10 | 0.12 | hook re-homex2 missing |
| S11 | PASS | KILLED redis3 pid=509586 (sg4) | sg4 0.63 | 1.91 | 10.77 (+1.65) | 0 | 0.0 | 695.8 | 0 | 0.00 | 1.03 | hook all-durable re-homex2 |
| S12 | PASS | KILLED redis3 pid=520079 (sg4) | sg4 0.81 | 1.29 | 10.91 (+1.79) | 0 | 0.0 | 19.0 | 0 | 0.12 | 0.14 | hookx3 all-durable re-homex2 missing |
| S13 | PASS | KILLED redis3 pid=570156 (sg4) | sg4 0.71 | 2.05 | 10.92 (+1.80) | 0 | 0.0 | 33.2 | 0 | 0.00 | 1.03 | hookx2 all-durable re-homex2 |
