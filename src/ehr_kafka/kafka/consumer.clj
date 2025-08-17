(ns ehr-kafka.kafka.consumer
  (:require [jackdaw.client :as jc]
            [jackdaw.client.log :as jcl]
            [jackdaw.serdes :as js]
            [ehr-kafka.fhir.converter :as fhir]
            [clojure.tools.logging :as log]
            [clojure.data.json :as json])
  (:import [org.apache.kafka.clients.consumer ConsumerConfig KafkaConsumer]
           [java.time Duration]
           [java.util Properties]))

(defn consumer-config
  "Create Kafka consumer configuration"
  [bootstrap-servers group-id]
  {ConsumerConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers
   ConsumerConfig/GROUP_ID_CONFIG group-id
   ConsumerConfig/KEY_DESERIALIZER_CLASS_CONFIG "org.apache.kafka.common.serialization.StringDeserializer"
   ConsumerConfig/VALUE_DESERIALIZER_CLASS_CONFIG "org.apache.kafka.common.serialization.StringDeserializer"
   ConsumerConfig/AUTO_OFFSET_RESET_CONFIG "earliest"})

(defn create-consumer
  "Create Kafka consumer"
  [bootstrap-servers group-id]
  (jc/consumer (consumer-config bootstrap-servers group-id)))

(defn subscribe-to-topics
  "Subscribe consumer to topics"
  [consumer topics]
  (jc/subscribe consumer topics))

(defn process-ehr-message
  "Process EHR message and convert to FHIR"
  [message]
  (try
    (let [data (json/read-str (:value message) :key-fn keyword)
          ehr-type (:type data)
          ehr-data (:data data)]
      (->> ehr-data
           (fhir/convert-ehr-to-fhir ehr-type)
           (fhir/fhir->json)))
    (catch Exception e
      (log/error e "Failed to process EHR message")
      nil)))

(defn process-fhir-message
  "Process FHIR message and convert to target EHR format"
  [message]
  (try
    (let [data (json/read-str (:value message) :key-fn keyword)
          fhir-data (:data data)
          target-ehr-system (:target-ehr-system data)]
      (->> fhir-data
           (fhir/json->fhir "Resource")
           (fhir/convert-fhir-to-ehr target-ehr-system)))
    (catch Exception e
      (log/error e "Failed to process FHIR message")
      nil)))

(defn start-consumer-loop
  "Start consumer loop in a separate thread"
  [consumer producer topics]
  (let [running (atom true)
        thread (Thread.
                (fn []
                  (try
                    (while @running
                      (->> (jc/poll consumer (Duration/ofMillis 100))
                           (run! (fn [message]
                                   (let [topic (:topic message)]
                                     (case topic
                                       (:ehr-data topics) (when-let [fhir-data (process-ehr-message message)]
                                                           (let [key (:key message)
                                                                 result-topic (:fhir-data topics)]
                                                             (jc/produce! producer {:topic-name result-topic}
                                                                         key fhir-data)))
                                       (:fhir-data topics) (when-let [ehr-data (process-fhir-message message)]
                                                            (let [key (:key message)
                                                                  result-topic (:ehr-data topics)]
                                                              (jc/produce! producer {:topic-name result-topic}
                                                                          key ehr-data)))
                                       (log/warn "Received message from unknown topic:" topic)))))))
                    (catch Exception e
                      (log/error e "Error in consumer loop"))
                    (finally
                      (log/info "Consumer loop stopped")
                      (jc/close consumer)))))]
    (.start thread)
    {:thread thread
     :running running}))

(defn start-consumer
  "Start Kafka consumer and add it to system map"
  [system]
  (log/info "Starting Kafka consumer")
  (let [bootstrap-servers (get-in system [:kafka :bootstrap-servers])
        group-id (get-in system [:kafka :group-id])
        topics (get-in system [:kafka :topics])
        consumer (create-consumer bootstrap-servers group-id)
        producer (get-in system [:kafka :producer])
        topic-list [(topics :ehr-data) (topics :fhir-data)]]
    
    (subscribe-to-topics consumer topic-list)
    (let [consumer-loop (start-consumer-loop consumer producer topics)]
      (-> system
          (assoc-in [:kafka :consumer] consumer)
          (assoc-in [:kafka :consumer-loop] consumer-loop)))))

(defn stop-consumer
  "Stop Kafka consumer"
  [system]
  (when-let [consumer-loop (get-in system [:kafka :consumer-loop])]
    (log/info "Stopping Kafka consumer")
    (reset! (:running consumer-loop) false)
    (.join (:thread consumer-loop)))
  (-> system
      (update-in [:kafka] dissoc :consumer)
      (update-in [:kafka] dissoc :consumer-loop)))
