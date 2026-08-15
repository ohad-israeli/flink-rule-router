FROM confluentinc/cp-flink:1.20.5-cp2-java17
COPY filter-route-job.jar /opt/flink/usrlib/filter-route-job.jar
# Azure Blob checkpoint storage (wasbs://) - not bundled in the base image's
# /opt/flink/plugins/, and Flink only loads filesystem plugins from a
# subdirectory of plugins/, one jar per plugin dir (classloader isolation).
COPY plugins/azure-fs-hadoop /opt/flink/plugins/azure-fs-hadoop
