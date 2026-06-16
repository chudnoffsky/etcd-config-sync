# удобные команды для разработки, запуск: make <цель>
.PHONY: install install-dev test unit integration benchmark lint run clean

install:        ## установить зависимости сервиса
	pip install -r requirements.txt

install-dev:    ## установить зависимости для разработки и тестов
	pip install -r requirements-dev.txt

test:           ## прогнать все тесты (на встроенном тест дабле)
	pytest

unit:           ## только unit-тесты (быстро, без сети)
	pytest -m "not integration and not benchmark"

integration:    ## интеграционные тесты
	pytest -m integration

benchmark:      ## бенчмарк полной синхронизации с отчетом
	pytest -m benchmark -s

run:            ## запустить сервис с config.yaml
	python -m etcd_config_sync --config config.yaml

clean:          ## удалить мусор
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	rm -rf .pytest_cache *.egg-info
