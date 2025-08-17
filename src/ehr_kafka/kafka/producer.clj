(ns ehr-kafka.kafka.producer
  (:require [jackdaw.client :as jc]
            [jackdaw.client.log :as jcl]
            [jackdaw.serdes :as js]
            [clojure.tools.logging :as log])
  (:import [org.apache.kafka.clients.producer ProducerConfig KafkaProducer ProducerRecord]))

(defn producer-config
  "Create Kafka producer configuration"
  [bootstrap-servers]
  {ProducerConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers
   ProducerConfig/KEY_SERIALIZER_CLASS_CONFIG "org.apache.kafka.common.serialization.StringSerializer"
   ProducerConfig/VALUE_SERIALIZER_CLASS_CONFIG "org.apache.kafka.common.serialization.StringSerializer"
   ProducerConfig/ACKS_CONFIG "all"})

(defn create-topic-config
  "Create Kafka topic configuration"
  [topic-name]
  {:topic-name topic-name
   :partition-count 1
   :replication-factor 1
   :topic-config {}
   :key-serde (js/string-serde)
   :value-serde (js/string-serde)})

(defn create-producer
  "Create Kafka producer"
  [bootstrap-servers]
  (jc/producer (producer-config bootstrap-servers)))

(defn send-message
  "Send message to Kafka topic using thread-last macro"
  [producer topic-name key value]
  (try
    (->> (ProducerRecord. topic-name key value)
         (.send producer)
         (.get)
         (fn [metadata]
           (log/info "Message sent to topic" topic-name
                    "partition" (.partition metadata)
                    "offset" (.offset metadata))
           metadata))
    (catch Exception e
      (log/error e "Failed to send message to Kafka")
      nil)))

(defn start-producer
  "Start Kafka producer and add it to system map"
  [system]
  (log/info "Starting Kafka producer")
  (let [bootstrap-servers (get-in system [:kafka :bootstrap-servers])
        producer (create-producer bootstrap-servers)]
    (assoc-in system [:kafka :producer] producer)))

(defn stop-producer
  "Stop Kafka producer"
  [system]
  (when-let [producer (get-in system [:kafka :producer])]
    (log/info "Stopping Kafka producer")
    (.close producer))
  (update-in system [:kafka] dissoc :producer))
