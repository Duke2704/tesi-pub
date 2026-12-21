FROM python:3.10-bookworm as sumo_builder 

# install SUMO
USER root
RUN apt-get -y update
RUN apt-get -y update && \
    apt-get install -y --no-install-recommends \
        git \
        cmake \
        g++ \
        libxerces-c-dev \
        libfox-1.6-dev \
        libgdal-dev \
        libproj-dev \
        libgl2ps-dev \
        swig && \
    apt-get clean && rm -rf /var/lib/apt/lists/*
RUN git clone --recursive https://github.com/eclipse/sumo
WORKDIR sumo
RUN git checkout tags/v1_18_0
ENV SUMO_HOME="$PWD"
RUN mkdir build/cmake-build
WORKDIR build/cmake-build
RUN cmake ../..
RUN make -j$(nproc)

FROM apache/airflow:2.11.0-python3.10

USER root
WORKDIR /home/airflow
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        libxerces-c-dev \
        libproj-dev \
        libfox-1.6-0 \
        libpq-dev \
        gdal-bin \
        libgdal-dev \
        libgl2ps-dev \
        wget \
        unzip \
        gosu && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*
USER airflow
RUN mkdir -p sumo
RUN wget https://sumo.dlr.de/daily/sumo-win64extra-git.zip && unzip sumo-win64extra-git.zip
COPY --from=sumo_builder /sumo/bin /home/airflow/sumo/bin
COPY --from=sumo_builder /sumo/data /home/airflow/sumo/data
COPY --from=sumo_builder /sumo/tools /home/airflow/sumo/tools
COPY ./requirements.txt .
COPY ./shapefiles ./shapefiles
COPY ./typemaps/osmNetconvertUrbanBolognatyp.xml /home/airflow/sumo/data/typemap
ENV SUMO_HOME="/home/airflow/sumo"
ENV NIGHTLY_SUMO_HOME="/home/airflow/sumo-git"
ENV BOLOGNA_SHAPEFILES_FOLDER="/home/airflow/shapefiles/bologna_census"
ENV PATH="${SUMO_HOME}/bin:${PATH}"

ENV AIRFLOW_VERSION=2.11.0
ENV PYTHON_MAJOR_MINOR_VERSION=3.10
ENV CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_MAJOR_MINOR_VERSION}.txt"

RUN pip install --no-cache-dir -r requirements.txt --constraint "${CONSTRAINT_URL}"
