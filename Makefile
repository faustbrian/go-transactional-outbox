.PHONY: recovery migration-integration

recovery:
	./scripts/run-recovery-exercises.sh

migration-integration:
	./scripts/check-go-migrations.sh
