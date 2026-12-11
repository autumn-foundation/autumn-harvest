## Performance — side-effect replay match builds its diagnostic only on divergence

`HistoryMatcher::match_side_effect_event` built the `expected` string and the
legacy marker name on every call. Now it builds `expected` only when the match
diverges, and compares the legacy marker name without an allocation. On a
1000-event mixed history, callgrind drops from 1,795,744 to 1,099,454
instructions, and dhat drops from 1,762 to 512 allocations.
