.PHONY: up demo report test logs down peek

up:
	docker compose up -d --build processor
demo: up        ## runs ~6 min of wall time = 3h of simulated telemetry
	docker compose up producer
	sleep 5
	$(MAKE) report
report:
	docker compose run --rm report
test:
	docker compose build processor && docker compose run --rm tests
logs:
	docker compose logs -f processor
peek:           ## last few alerts straight from the topic
	docker compose exec redpanda rpk topic consume telemetry.alerts -n 5 -o -5
down:
	docker compose down -v
