### Enhancements

* Races that use an Elasticsearch metrics store finish faster. Rally's queries for the race results now skip the metrics indices that only hold data from before the race, instead of searching all of them.
