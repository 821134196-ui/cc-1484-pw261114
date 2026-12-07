.PHONY: help demo test compile clean

help:
	@echo "make demo    运行端到端演示（产物 ./demo-run/）"
	@echo "make test    运行全部 unittest"
	@echo "make compile 语法编译检查"
	@echo "make clean   清理演示产物与缓存"

demo:
	python3 run_demo.py

test:
	python3 -m unittest discover -s tests -v

compile:
	python3 -m py_compile sparsevol/*.py run_demo.py tests/*.py

clean:
	rm -rf demo-run /tmp/sv-* .pytest_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
