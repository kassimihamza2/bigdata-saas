# Meme base que le cluster => meme version de Python entre driver et executors
FROM apache/spark:3.5.1-python3
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3-pip \
    && rm -rf /var/lib/apt/lists/* \
    && pip3 install --no-cache-dir pyspark==3.5.1 jupyterlab pandas matplotlib
WORKDIR /workspace
EXPOSE 8888
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--allow-root", "--no-browser", "--ServerApp.token=", "--ServerApp.password=", "--notebook-dir=/workspace"]
