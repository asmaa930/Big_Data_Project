
import groovy.json.JsonSlurper
import groovy.json.JsonOutput
import org.apache.nifi.processor.io.InputStreamCallback
import org.apache.nifi.processor.io.StreamCallback

/*
 * Real-time E-Sports telemetry ETL / data quality.
 *
 * - Fixes known data issues.
 * - Recovers killerId for validated event types.
 * - Rejects invalid events.
 * - Records data quality issues.
 * - Marks cleaned events as processed.
 */

def flowFile = session.get()

if (flowFile == null) {
    return
}

try {
    String inputJson = ""

    session.read(flowFile, { inputStream ->
        inputJson = inputStream.getText("UTF-8")
    } as InputStreamCallback)

    def event = new JsonSlurper().parseText(inputJson)

    if (!(event instanceof Map)) {
        throw new IllegalArgumentException("Event must be a JSON object")
    }

    def issues = []
    def errors = []

    // Mandatory identifiers.
    ["matchId", "eventId", "type"].each { field ->
        if (event[field] == null) {
            errors.add("Missing identifier: ${field}")
        }
    }

    // Normalize event type.
    if (event.type instanceof String) {
        String normalized = event.type.trim().toUpperCase()

        if (normalized != event.type) {
            event.type = normalized
            issues.add("Event type normalized")
        }
    }

    // Correct invalid event type.
    if (event.type == "CHAMPION_KIL") {
        event.type = "CHAMPION_KILL"
        issues.add("Corrected invalid event type")
    }

    /*
     * Recover killerId from participantId.
     *
     * Participant IDs:
     * 1-5  -> Team 100
     * 6-10 -> Team 200
     *
     * CHAMPION_KILL:
     * participantId and victimId must belong to opposite teams.
     *
     * ELITE_MONSTER_KILL:
     * participant team must match killerTeamId.
     *
     * BUILDING_KILL / TURRET_PLATE_DESTROYED:
     * participant team must be opposite to teamId.
     *
     * CHAMPION_SPECIAL_KILL / WARD_KILL:
     * Keep participantId as the credited actor.
     * Spark uses participantId directly for these events.
     */

    if (
        event.killerId == null &&
        event.participantId instanceof Number
    ) {
        int actor = event.participantId.intValue()

        boolean validActor = actor >= 1 && actor <= 10

        if (validActor) {
            int actorTeam = actor <= 5 ? 100 : 200
            int opponentTeam = actorTeam == 100 ? 200 : 100

            boolean shouldRecover = false

            switch (event.type) {

                case "CHAMPION_KILL":
                    if (event.victimId instanceof Number) {
                        int victim = event.victimId.intValue()

                        boolean validVictim =
                            victim >= 1 && victim <= 10

                        boolean oppositeTeams =
                            (actor <= 5 && victim >= 6) ||
                            (actor >= 6 && victim <= 5)

                        shouldRecover =
                            validVictim && oppositeTeams
                    }
                    break

                case "ELITE_MONSTER_KILL":
                    if (event.killerTeamId instanceof Number) {
                        shouldRecover =
                            event.killerTeamId.intValue() == actorTeam
                    }
                    break

                case "BUILDING_KILL":
                case "TURRET_PLATE_DESTROYED":
                    if (event.teamId instanceof Number) {
                        int structureTeam = event.teamId.intValue()

                        shouldRecover =
                            [100, 200].contains(structureTeam) &&
                            structureTeam == opponentTeam
                    }
                    break
            }

            if (shouldRecover) {
                event.killerId = actor
                issues.add("Recovered killerId from participantId")
            }
        }
    }

    // Handle invalid item ID.
    if (
        event.type == "ITEM_PURCHASED" &&
        event.itemId instanceof Number &&
        event.itemId.intValue() == -1
    ) {
        event.itemId = null
        issues.add("Invalid itemId replaced with null")
    }

    // Reject negative timestamps.
    if (
        event.timestamp instanceof Number &&
        event.timestamp.longValue() < 0
    ) {
        errors.add("Negative timestamp")
    }

    // Event-specific expected fields.
    def expectedFields = [
        "ITEM_PURCHASED": ["itemId"],
        "CHAMPION_KILL": ["victimId"],
        "WARD_PLACED": ["wardType"],
        "ELITE_MONSTER_KILL": ["monsterType"],
        "SKILL_LEVEL_UP": ["skillSlot"]
    ]

    expectedFields[event.type]?.each { field ->
        if (event[field] == null) {
            issues.add("Missing expected field: ${field}")
        }
    }

    // Reject invalid events.
    if (!errors.isEmpty()) {
        throw new IllegalArgumentException(errors.join("; "))
    }

    // Preserve data quality information.
    event["dataQualityIssues"] = issues
    event["etlProcessed"] = true

    String outputJson = JsonOutput.toJson(event)

    flowFile = session.write(flowFile, { inputStream, outputStream ->
        outputStream.write(outputJson.getBytes("UTF-8"))
    } as StreamCallback)

    session.transfer(flowFile, REL_SUCCESS)

} catch (Exception e) {
    log.error("Failed to process event", e)
    session.transfer(flowFile, REL_FAILURE)
}
