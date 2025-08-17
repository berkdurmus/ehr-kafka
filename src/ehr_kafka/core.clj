(ns ehr-kafka.core
  (:gen-class)
  (:require [ehr-kafka.kafka.producer :as producer]
            [ehr-kafka.kafka.consumer :as consumer]
            [ehr-kafka.fhir.converter :as fhir]
            [ehr-kafka.api.server :as server]
            [clojure.tools.logging :as log]))

(defn start-system
  "Starts all components of the EHR interoperability system"
  [config]
  (log/info "Starting EHR Interoperability Platform")
  (-> config
      (server/start-server)
      (producer/start-producer)
      (consumer/start-consumer)))

(defn stop-system
  "Stops all components of the EHR interoperability system"
  [system]
  (log/info "Stopping EHR Interoperability Platform")
  (->> system
       (consumer/stop-consumer)
       (producer/stop-producer)
       (server/stop-server)))

(defn -main
  "Entry point for the EHR Interoperability Platform"
  [& args]
  (let [config {:server {:port 8080}
                :kafka {:bootstrap-servers "localhost:9092"
                        :group-id "ehr-interop"
                        :topics {:ehr-data "ehr-data-topic"
                                 :fhir-data "fhir-data-topic"}}}
        system (start-system config)]
    
    ;; Add shutdown hook
    (.addShutdownHook (Runtime/getRuntime)
                      (Thread. #(stop-system system)))
    
    (log/info "EHR Interoperability Platform started. Press Ctrl+C to stop.")))
