## Phase — DagSlotScheduler::min_slots starts at the work bound
`min_slots` built the downstream edge lists and a full placement list for
every slot count that it probed. It now builds the edge lists once, and
builds placements only for the slot count that it returns. The scan starts
at `ceil(work / target)` slots, because fewer slots cannot hold the work in
time. The result is identical. Callgrind on the new
`dag_slot_schedule_profile` harness at 2000 tasks: 90.8M to 15.7M
instructions. dhat blocks: 111,390 to 20,223.
