# THIS IS NOT A PYTHON FILE. IT IS PSEUDOCODE WRITTEN IN A STYLE SIMILAR TO PYTHON.
# IT IS MEANT TO CONVEY THE ALGORITHM IN A CLEAR WAY, NOT TO BE EXECUTED AS PYTHON CODE.

# --- STATE VARIABLES AT PROCESS p_i IN GROUP g_0 ---
clock = 0
Phase = map M -> {START, PROPOSED, ACCEPTED, COMMITTED} # Defaults to START
LocalTS = map M -> (time, group)
GlobalTS = map M -> (time, group)
Delivered = map M -> Boolean                            # Defaults to FALSE
status = in {LEADER, FOLLOWER, RECOVERING}
cballot = null # BALLOT = (sequence_number, process_id)
ballot = null
Cur_leader = map G -> Process
max_delivered_gts = null
freezed_objects = set(Object, Group, Time) # local time of freezing.
MsgStatus = map M -> (NOOP, NORMAL)
sent_migrate_messages = set(Object, Group, Time) # to avoid sending multiple migrate messages infinitely.

# shard scheduler related.
CROSS_SHARD_PENALTY = 2
INTRA_SHARD_PENALTY = 1
WINDOW_SIZE = 100

current_load = 0
recent_costs = SlidingWindow(max_size=WINDOW_SIZE)
alignment_vector = map Object -> (map Group -> Int)

# --- 1. MULTICASTING ---
def multicast(m):
    involved_shards = {Cur_owner[obj] for obj in objects(m)}
    m.main_shard <- shard with lowest load among involved_shards

    send MULTICAST(m) to {Cur_leader[g] for g in dest(m)}


# --- 2. LEADER INITIATES PROPOSAL ---
upon receiving MULTICAST(m):
    require status == LEADER

    if Phase[m] == START:

        clock = clock + 1
        LocalTS[m] = (clock, g_0)

        dest_shard <- m.main_shard
        if dest_shard != g_0: # if i migrate to myself i ignore this.
            for obj in own_objs(m): # freeze new objects if necessary.
                if ShouldMigrate(O, dest_shard): # i should migrate this object according to the underlying algorithm.
                    Freeze(O, dest_shard, clock)        # so i should freeze it, along with its destination shard.

            if freezed_objects(m) not empty: # if THIS message has freezed objects it owns.. whether just freezed or freezed before,
                MsgStatus[m] = NOOP
            else:
                MsgStatus[m] = NORMAL

        Phase[m] = PROPOSED


    send ACCEPT(m, g_0, cballot, LocalTS[m], MsgStatus[m], FreezedObjects) to dest(m)

def ShouldMigrate(obj):
    V = alignment_vector[obj]
    sh = g_0

    alignment_to_current = V[sh]
    alignment_to_others = sum(V.values()) - V[sh]

    if (CROSS_SHARD_PENALTY * alignment_to_current) < alignment_to_others:
        return True1

    return False

when for some (obj, dest_shard, freeze_time) in freezed_objects :
    if all messages related to obj with LocalTS <= freeze_time are Delivered:
        pre status == LEADER # and i am the leader of g_0
        pre (obj, dest_shard, freeze_time) not in sent_migrate_messages

        migrate_message = MIGRATE(obj, declared_obj_set={o_g_0, o_mainshard}) # these are hack objects to facilitate the dest(m) function as the destination is bsaed on the shard that owns them.
        send multicast(migrate_message)
        # add to set to avoid sending multiple migrate messages infinitely.
        sent_migrate_messages.add((obj, dest_shard, freeze_time))



# --- 3. FOLLOWERS/LEADERS ACCEPT PROPOSAL ---
upon receiving ACCEPT(m, g, Bal(g), Lts(g), status_m, freezed_objects):
    # Note: Bal_g and Lts_g are arrays of ballots/timestamps for all g in dest(m)
    require status in {FOLLOWER, LEADER}
    require cballot == Bal(g_0)
    require received ACCEPT for every g in dest(m)

    if Phase[m] in {START, PROPOSED}:
        Phase[m] = ACCEPTED
        LocalTS[m] = Lts(g_0)

        if any g in dest(m) where status_m == NOOP:
            MsgStatus[m] = NOOP
        else:
            MsgStatus[m] = NORMAL

        freezed_objects = freezed_objects from g_0 # the leader is responsible for telling the followers about the freezed objects, so we take it from the leader's message.

        # Speculatively advance clock to the max proposed time
        max_proposed_time = max({time(Lts(g)) for g in dest(m)})
        clock = max(max_proposed_time, clock)

        for g in dest(m):
            send ACCEPT_ACK(m, g_0, Bal) to leader(Bal(g))


# --- 4. LEADER COMMITS MESSAGE ---
upon receiving ACCEPT_ACK(m, g, Bal):
    require received from a quorum in each g in dest(m)
            AND previously received ACCEPT for every g in dest(m)
            # ^ this ensures that we get the acks from the same state and not some old ack.
    require status == LEADER
    require cballot == Bal(g_0)

    GlobalTS[m] = max({Lts(g) for g in dest(m)})
    Phase[m] = COMMITTED

    # Try to deliver any committed messages
    deliverable_messages = {m_prime for m_prime in M if
                            Phase[m_prime] == COMMITTED and
                            Delivered[m_prime] == FALSE}

    for m_prime in deliverable_messages sorted by GlobalTS[m_prime]:
        # Ensure no uncommitted message has a lower local timestamp
        safe_to_deliver = True
        for m_double_prime in M:
            if Phase[m_double_prime] in {PROPOSED, ACCEPTED}:
                if LocalTS[m_double_prime] <= GlobalTS[m_prime]:
                    safe_to_deliver = False

        if safe_to_deliver:
            Delivered[m_prime] = TRUE
            send DELIVER(m_prime, cballot, LocalTS[m_prime], GlobalTS[m_prime], MsgStatus[M]) to g_0


# --- 5. PROCESS DELIVERS MESSAGE ---
upon receiving DELIVER(m, b, lts, gts, status_m):
    require status in {FOLLOWER, LEADER}
    require cballot == b
    require max_delivered_gts < gts

    Phase[m] = COMMITTED
    LocalTS[m] = lts
    GlobalTS[m] = gts
    MsgStatus[m] = status_m
    clock = max(clock, time(gts))
    max_delivered_gts = gts

    if status_m == NOOP:
        send CLIENT_ERROR(m, "NOOP message - not executing due to migration. please try when migration is done.") to client(m)
        return # Don't execute the message if it's a NOOP (e.g. due to migration)

    if is_migrate(m):
        apply_migration(m, g_0)
        return

    update_scheduler_state(m)

    deliver(m)

def update_scheduler_state(m):
    is_cross_shard = len(dest(m)) > 1
    cost = CROSS_SHARD_PENALTY if is_cross_shard else INTRA_SHARD_PENALTY

    recent_costs.push(cost)
    current_load += cost

    if recent_costs.length > WINDOW_SIZE:
        oldest_cost = recent_costs.pop_front()
        current_load -= oldest_cost

    involved_shards = dest(m)
    for obj in own_objs(m):
        for shard in involved_shards:
            if shard != g_0:
                alignment_vector[obj][shard] += cost

def apply_migration(m, g_0):
    obj = m.obj

    if g_0 == m.source_shard:
        remove(obj) from local state
        remove (obj, _, _) from freezed_objects
        remove(obj) from alignment_vector

    elif g_0 == m.dest_shard:
        create(obj) in local state
        Cur_owner[obj] = g_0
        alignment_vector[obj] = {}

# --- 6. RETRYING A STUCK MESSAGE ---
def retry(m):
    require Phase[m] in {PROPOSED, ACCEPTED}

    send MULTICAST(m) to {Cur_leader[g] for g in dest(m)}


# --- 7. INITIATING LEADER RECOVERY ---
def recover():
    """Line 35: A process attempts to become the new leader."""
    # Pick a new ballot (sequence_number, process_id) higher than current 'ballot'
    new_ballot = generate_higher_ballot(ballot, p_i)
    send NEWLEADER(new_ballot) to g_0


# --- 8. VOTING FOR A NEW LEADER ---
upon receiving NEWLEADER(b) from p_j:
    """Line 37: Followers receive a bid for a new leader."""
    require b > ballot

    status = RECOVERING
    ballot = b

    # Send current state as a vote/acknowledgement
    send NEWLEADER_ACK(ballot, cballot, clock, Phase, LocalTS, GlobalTS, FreezedOjects, MsgStatus) to p_j


# --- 9. NEW LEADER COMPUTES NEW STATE ---
upon receiving NEWLEADER_ACK(b, cballot_j, clock_j, Phase_j, LocalTS_j, GlobalTS_j, FreezedObjects_j, MsgStatus_j):
    """Line 42: Prospective leader gathers state from a quorum."""
    require received from a quorum in g_0
    require status == RECOVERING
    require ballot == b

    # Clear current state to rebuild it from the quorum
    Phase.clear()
    LocalTS.clear()
    GlobalTS.clear()
    FreezedObjects.clear()
    MsgStatus.clear()

    # Find the processes that were part of the most recent active ballot
    max_cballot = max({cballot_p_j for p_j in quorum})
    J = {j for j in quorum if cballot_j == max_cballot}

    # Rebuild message states based on Paxos-like rules
    for m in all_messages_seen_by_quorum:
        if exists_in_quorum(j: Phase_j[m] == COMMITTED):
            Phase[m] = COMMITTED
            LocalTS[m] = get_committed_LocalTS(j)[m]
            GlobalTS[m] = get_committed_GlobalTS(j)[m]

        elif exists_in_J(j: Phase_j[m] == ACCEPTED):
            Phase[m] = ACCEPTED
            LocalTS[m] = get_accepted_LocalTS(j)[m]

    # build the freezed objects and the msg status from the latest one.
    # find the message with the maximum local timestamp among the messages in J, and take the freezed objects and msg status from that message's state accepted.
    latest_message = argmax_{m in all_messages_seen_by_J} (max({LocalTS_j[m] for j in J if Phase_j[m] in {ACCEPTED, COMMITTED}}))
    FreezedObjects = FreezedObjects that was piggybacked with the latest_message

    for (obj, g_dest, f_time) in list(FreezedObjects): # check committed messages and if the migration is already comitted
        for m in all_messages_seen_by_quorum:
            if Phase[m] == COMMITTED and is_migrate(m) and m.obj == obj and time(LocalTS[m]) > f_time and g_0 == source_shard(obj):
                    remove (obj, g_dest, f_time) from FreezedObjects
    # if one of the messages, seen by the latest ballot set is a NOOP then the message is a NOOP, otherwise it's normal.
    for m in all_messages_seen_by_quorum:
        if exists_in_J(j: MsgStatus_j[m] == NOOP):
            MsgStatus[m] = NOOP
        else:
            MsgStatus[m] = NORMAL

    clock = max({clock_j for j in quorum})
    cballot = b

    # Push the reconciled state to the rest of the group
    send NEW_STATE(b, clock, Phase, LocalTS, GlobalTS, FreezedObjects, MsgStatus) to g_0 \ {p_i}


# --- 10. FOLLOWERS ADOPT NEW STATE ---
upon receiving NEW_STATE(b, new_clock, new_Phase, new_LocalTS, new_GlobalTS, new_FreezedObjects, new_MsgStatus)
               from p_j
    """Line 57: Followers sync their state with the newly established leader."""
    require status == RECOVERING
    require ballot == b

    status = FOLLOWER
    cballot = b
    clock = new_clock
    Phase = new_Phase
    LocalTS = new_LocalTS
    GlobalTS = new_GlobalTS
    FreezedObjects = new_FreezedObjects
    MsgStatus = new_MsgStatus

    send NEWSTATE_ACK(b) to p_j


# --- 11. NEW LEADER RESUMES NORMAL OPERATION ---
upon receiving NEWSTATE_ACK(b):
    """Line 63: Leader finishes recovery once a quorum of followers are synced."""
    require received from a quorum in g_0 (including self)
    require status == RECOVERING
    require ballot == b

    status = LEADER

    # Redeliver any committed messages to ensure the whole group is fully synced
    deliverable_messages = {m_prime for m_prime in M if
                            Phase[m_prime] == COMMITTED}

    for m_prime in deliverable_messages sorted by GlobalTS[m_prime]:
        # Ensure no accepted message from a previous ballot could get a lower timestamp
        safe_to_deliver = True
        for m_double_prime in M:
            if Phase[m_double_prime] == ACCEPTED:
                if LocalTS[m_double_prime] <= GlobalTS[m_prime]:
                    safe_to_deliver = False

        if safe_to_deliver:
            Delivered[m_prime] = TRUE
            send DELIVER(m_prime, cballot, LocalTS[m_prime], GlobalTS[m_prime]) to g_0
