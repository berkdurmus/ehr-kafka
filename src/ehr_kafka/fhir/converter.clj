(ns ehr-kafka.fhir.converter
  (:require [clojure.data.json :as json]
            [clojure.tools.logging :as log]
            [clojure.string :as str])
  (:import [ca.uhn.fhir.context FhirContext]
           [ca.uhn.fhir.parser IParser]
           [org.hl7.fhir.r4.model Patient Observation Medication Bundle Resource]))

;; Create FHIR context and parsers
(def fhir-context (FhirContext/forR4))
(def json-parser (.newJsonParser fhir-context))
(def xml-parser (.newXmlParser fhir-context))

(defn parse-fhir
  "Parse FHIR content into a FHIR resource"
  [content content-type]
  (try
    (case content-type
      "application/fhir+json" (.parseResource json-parser content)
      "application/fhir+xml" (.parseResource xml-parser content)
      (throw (ex-info "Unsupported content type" {:content-type content-type})))
    (catch Exception e
      (log/error e "Failed to parse FHIR content")
      nil)))

(defn fhir->json
  "Convert FHIR resource to JSON string"
  [resource]
  (.encodeResourceToString json-parser resource))

(defn json->fhir
  "Convert JSON string to FHIR resource"
  [json-str resource-type]
  (.parseResource json-parser resource-type json-str))

(defn extract-patient-data
  "Extract key patient data from FHIR Patient resource using thread-last macro"
  [patient]
  (->> patient
       (fn [p]
         {:id (.getIdElement p)
          :identifiers (->> (.getIdentifier p)
                           (map (fn [id]
                                  {:system (.getSystem id)
                                   :value (.getValue id)}))
                           (into []))
          :name (->> (.getName p)
                     (first)
                     (#(when % 
                         {:family (.getFamily %)
                          :given (->> (.getGiven %)
                                     (map str)
                                     (into []))})))
          :gender (.getGenderElement p)
          :birthDate (.getBirthDateElement p)})
       (into {})))

(defn extract-observation-data
  "Extract key observation data from FHIR Observation resource using thread-last macro"
  [observation]
  (->> observation
       (fn [o]
         {:id (.getIdElement o)
          :status (.getStatus o)
          :code (->> (.getCode o)
                     (.getCoding)
                     (first)
                     (#(when %
                         {:system (.getSystem %)
                          :code (.getCode %)
                          :display (.getDisplay %)})))
          :subject (->> (.getSubject o)
                        (#(when %
                            {:reference (.getReference %)
                             :type (.getReferenceElement %)})))
          :value (when (.hasValueQuantity o)
                   (let [value (.getValueQuantity o)]
                     {:value (.getValue value)
                      :unit (.getUnit value)
                      :system (.getSystem value)
                      :code (.getCode value)}))})
       (into {})))

(defn convert-ehr-to-fhir
  "Convert proprietary EHR data to FHIR using thread-last macro.
   This is a simplified example that would be expanded for real EHR formats."
  [ehr-data ehr-type]
  (try
    (let [data (if (string? ehr-data) 
                 (json/read-str ehr-data :key-fn keyword)
                 ehr-data)]
      (->> data
           (case ehr-type
             "patient" (fn [d]
                         (doto (Patient.)
                           (.addIdentifier (doto (org.hl7.fhir.r4.model.Identifier.)
                                             (.setSystem (:id-system d))
                                             (.setValue (:id-value d))))
                           (.addName (doto (org.hl7.fhir.r4.model.HumanName.)
                                       (.setFamily (:last-name d))
                                       (.addGiven (:first-name d))))
                           (.setGender (org.hl7.fhir.r4.model.Enumerations$AdministrativeGender/fromCode (:gender d)))
                           (.setBirthDate (org.hl7.fhir.r4.model.DateType. (:birth-date d)))))
             "observation" (fn [d]
                            (doto (Observation.)
                              (.setStatus (org.hl7.fhir.r4.model.Observation$ObservationStatus/fromCode (:status d)))
                              (.setCode (doto (org.hl7.fhir.r4.model.CodeableConcept.)
                                          (.addCoding (doto (org.hl7.fhir.r4.model.Coding.)
                                                        (.setSystem (:code-system d))
                                                        (.setCode (:code d))
                                                        (.setDisplay (:display d))))))
                              (.setSubject (doto (org.hl7.fhir.r4.model.Reference.)
                                             (.setReference (str "Patient/" (:patient-id d)))))
                              (.setValue (doto (org.hl7.fhir.r4.model.Quantity.)
                                           (.setValue (double (:value d)))
                                           (.setUnit (:unit d))
                                           (.setSystem (:unit-system d))
                                           (.setCode (:unit-code d))))))
             (throw (ex-info "Unsupported EHR type" {:ehr-type ehr-type})))))
    (catch Exception e
      (log/error e "Failed to convert EHR data to FHIR")
      nil)))

(defn convert-fhir-to-ehr
  "Convert FHIR data to proprietary EHR format using thread-last macro.
   This is a simplified example that would be expanded for real EHR formats."
  [fhir-resource target-ehr-system]
  (try
    (let [resource-type (.fhirType fhir-resource)]
      (->> fhir-resource
           (case resource-type
             "Patient" (fn [patient]
                         (->> patient
                              (extract-patient-data)
                              (assoc {:type "patient"
                                      :ehr-system target-ehr-system}
                                     :data)))
             "Observation" (fn [observation]
                             (->> observation
                                  (extract-observation-data)
                                  (assoc {:type "observation"
                                          :ehr-system target-ehr-system}
                                         :data)))
             (throw (ex-info "Unsupported FHIR resource type" {:type resource-type})))
           (json/write-str)))
    (catch Exception e
      (log/error e "Failed to convert FHIR to EHR data")
      nil)))
