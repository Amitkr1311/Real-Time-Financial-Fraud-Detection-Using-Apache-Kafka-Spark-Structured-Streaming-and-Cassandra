FROM apache/spark:4.1.3

USER root
# CPU inference does not need XGBoost's optional CUDA/NCCL dependency.
RUN python3 -m pip install --no-cache-dir \
    numpy==2.2.6 scipy==1.15.3 cassandra-driver==3.29.2 \
    && python3 -m pip install --no-cache-dir --no-deps xgboost==3.2.0
USER spark
