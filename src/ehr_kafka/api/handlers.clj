(ns ehr-kafka.api.handlers
  (:require [clojure.tools.logging :as log]
            [clojure.data.json :as json]
            [ehr-kafka.fhir.converter :as fhir]
            [ehr-kafka.kafka.producer :as kafka]))

;; In-memory database for demo purposes
;; In a real application, you would use a proper database
(def ehr-db (atom {}))
(def fhir-db (atom {}))

(defn response
  "Create HTTP response with the given status and body"
  [status body]
  {:status status
   :body body})

(defn get-all-ehr-data
  "Get all EHR data"
  [system request]
  (->> @ehr-db
       (response 200)))

(defn get-ehr-data-by-id
  "Get EHR data by ID"
  [system request]
  (let [id (get-in request [:path-params :id])]
    (if-let [data (get @ehr-db id)]
      (response 200 data)
      (response 404 {:error "EHR data not found"}))))

(defn submit-ehr-data
  "Submit EHR data for conversion to FHIR"
  [system request]
  (try
    (let [data (get-in request [:body-params])
          id (or (:id data) (str (java.util.UUID/randomUUID)))
          ehr-data (assoc data :id id)
          producer (get-in system [:kafka :producer])
          topic (get-in system [:kafka :topics :ehr-data])]
      
      ;; Store in local DB
      (swap! ehr-db assoc id ehr-data)
      
      ;; Send to Kafka
      (->> (json/write-str ehr-data)
           (kafka/send-message producer topic id))
      
      (response 201 {:id id
                     :status "processing"
                     :message "EHR data submitted for FHIR conversion"}))
    (catch Exception e
      (log/error e "Failed to submit EHR data")
      (response 500 {:error "Failed to process EHR data"}))))

(defn get-all-fhir-resources
  "Get all FHIR resources"
  [system request]
  (->> @fhir-db
       (response 200)))

(defn get-fhir-resource
  "Get FHIR resource by type and ID"
  [system request]
  (let [resource-type (get-in request [:path-params :resource-type])
        id (get-in request [:path-params :id])
        key (str resource-type "/" id)]
    (if-let [resource (get @fhir-db key)]
      (response 200 resource)
      (response 404 {:error "FHIR resource not found"}))))

(defn submit-fhir-resource
  "Submit FHIR resource for conversion to EHR format"
  [system request]
  (try
    (let [content-type (get-in request [:headers "content-type"] "application/fhir+json")
          body (get-in request [:body])
          body-str (if (string? body) body (slurp body))
          resource (fhir/parse-fhir body-str content-type)]
      
      (if resource
        (let [resource-type (.fhirType resource)
              id (.getIdPart (.getIdElement resource))
              key (str resource-type "/" id)
              producer (get-in system [:kafka :producer])
              topic (get-in system [:kafka :topics :fhir-data])
              data {:data (fhir/fhir->json resource)
                    :target-ehr-system "example-ehr-system"}]
          
          ;; Store in local DB
          (swap! fhir-db assoc key resource)
          
          ;; Send to Kafka
          (->> (json/write-str data)
               (kafka/send-message producer topic key))
          
          (response 201 {:id key
                         :status "processing"
                         :message "FHIR resource submitted for EHR conversion"}))
        
        (response 400 {:error "Invalid FHIR resource"})))
    (catch Exception e
      (log/error e "Failed to submit FHIR resource")
      (response 500 {:error "Failed to process FHIR resource"}))))
