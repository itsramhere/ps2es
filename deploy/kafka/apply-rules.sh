#!/usr/bin/env bash
# Usage: apply-rules.sh BROKER RULES
# Makes Kafka's access rules the same as the file. Runs in a container of its own, see
# secure.yml. Starting the tool takes seconds, so it does only what is missing.
set -euo pipefail

export ACLS="/opt/kafka/bin/kafka-acls.sh --bootstrap-server $1 --command-config /etc/kafka/client.properties"

wanted=$(sed 's/#.*//' "$2" | awk 'NF { print $1, toupper($2), $3, $4, $5 }' | sort)

# Prints the rules in the same form.
present() {
    $ACLS --list | sed -nE \
        -e 's/.*resourceType=([A-Z_]+), name=([^,]+), patternType=([A-Z]+).*/on \1 \3 \2/p' \
        -e 's/.*principal=User:([^,]+), host=\*, operation=([A-Z_]+), permissionType=ALLOW.*/may \1 \2/p' |
        awk '$1 == "on" { on = $2 " " $3 " " $4 } $1 == "may" { print $2, $3, on }' | sort
}

# change --add|--remove RULES makes one call for all names that differ in nothing else.
change() {
    awk -v how="$1" 'NF {
        key = how " --force --allow-principal User:" $1 " --operation " $2 " --resource-pattern-type " $4
        names[key] = names[key] ($3 == "GROUP" ? " --group " : " --topic ") $5
    } END { for (key in names) print key names[key] }' <<<"$2" |
        tr '\n' '\0' | xargs -0 -r -P 4 -I{} bash -c '$ACLS {} >/dev/null'
}

have=$(present)
change --remove "$(comm -13 <(echo "$wanted") <(echo "$have"))"
change --add "$(comm -23 <(echo "$wanted") <(echo "$have"))"
[[ "$have" == "$wanted" ]] || have=$(present)
if [[ "$have" != "$wanted" ]]; then
    echo "Kafka's access rules differ from rules.txt:" >&2
    diff <(echo "$wanted") <(echo "$have") >&2
    exit 1
fi
