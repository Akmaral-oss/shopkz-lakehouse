# Цели записаны в форме "target: ; command", чтобы не зависеть от табов.
DATE ?= 2026-11-15

up:      ; docker compose up -d
down:    ; docker compose down -v
smoke:   ; python -m jobs.smoke_test
test:    ; pytest -q tests
data:    ; python -m data_gen.gen_postgres && python -m data_gen.gen_files && aws --endpoint-url http://localhost:9000 s3 sync _raw s3://raw/
run:     ; for j in extract_postgres ingest_files bronze_to_silver silver_to_gold load_clickhouse; do python -m jobs.$$j --run-date $(DATE) || exit 1; done
zip:     ; mkdir -p dist && zip -r dist/shopkz.zip shopkz -x "*/__pycache__/*"
