# Imagem única usada pelo Spark master, pelos workers e pelo JupyterLab.
# Usar a mesma imagem em todos garante a mesma versão de Spark e de Python
# no driver e nos executores (versões diferentes fazem o PySpark falhar).
FROM spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-spark.txt

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

RUN mkdir -p /opt/spark/events /workspace

# O entrypoint da imagem oficial troca para o usuário "spark", que não tem pasta
# home (o Jupyter precisa de uma). Aqui todos os processos rodam como root.
ENTRYPOINT []

ENV HOME=/root \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PATH="/opt/spark/bin:${PATH}" \
    PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip"

WORKDIR /workspace
