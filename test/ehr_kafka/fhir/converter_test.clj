(ns ehr-kafka.fhir.converter-test
  (:require [clojure.test :refer :all]
            [ehr-kafka.fhir.converter :as fhir]
            [clojure.data.json :as json])
  (:import [org.hl7.fhir.r4.model Patient HumanName Enumerations$AdministrativeGender]))

(deftest test-extract-patient-data
  (testing "Extract patient data using thread-last macro"
    (let [patient (doto (Patient.)
                    (.addIdentifier (doto (org.hl7.fhir.r4.model.Identifier.)
                                      (.setSystem "urn:example:mrn")
                                      (.setValue "12345")))
                    (.addName (doto (org.hl7.fhir.r4.model.HumanName.)
                                (.setFamily "Doe")
                                (.addGiven "John")))
                    (.setGender Enumerations$AdministrativeGender/MALE)
                    (.setBirthDate (org.hl7.fhir.r4.model.DateType. "1970-01-01")))
          result (fhir/extract-patient-data patient)]
      
      (is (= "Doe" (get-in result [:name :family])))
      (is (= ["John"] (get-in result [:name :given])))
      (is (= "MALE" (str (.getGenderElement patient)))))))

(deftest test-convert-ehr-to-fhir
  (testing "Convert EHR data to FHIR using thread-last macro"
    (let [ehr-data {:id-system "urn:example:mrn"
                    :id-value "12345"
                    :first-name "John"
                    :last-name "Doe"
                    :gender "male"
                    :birth-date "1970-01-01"}
          fhir-resource (fhir/convert-ehr-to-fhir ehr-data "patient")
          json-str (fhir/fhir->json fhir-resource)
          parsed-json (json/read-str json-str :key-fn keyword)]
      
      (is (instance? Patient fhir-resource))
      (is (= "John" (->> fhir-resource
                         (.getName)
                         (first)
                         (.getGiven)
                         (first)
                         (str))))
      (is (= "Doe" (->> fhir-resource
                        (.getName)
                        (first)
                        (.getFamily))))
      (is (= "male" (->> fhir-resource
                         (.getGender)
                         (.toCode))))
      (is (= "12345" (->> fhir-resource
                           (.getIdentifier)
                           (first)
                           (.getValue)))))))

(deftest test-convert-fhir-to-ehr
  (testing "Convert FHIR to EHR data using thread-last macro"
    (let [patient (doto (Patient.)
                    (.setId "patient-123")
                    (.addIdentifier (doto (org.hl7.fhir.r4.model.Identifier.)
                                      (.setSystem "urn:example:mrn")
                                      (.setValue "12345")))
                    (.addName (doto (org.hl7.fhir.r4.model.HumanName.)
                                (.setFamily "Doe")
                                (.addGiven "John")))
                    (.setGender Enumerations$AdministrativeGender/MALE)
                    (.setBirthDate (org.hl7.fhir.r4.model.DateType. "1970-01-01")))
          ehr-json (fhir/convert-fhir-to-ehr patient "example-ehr-system")
          ehr-data (json/read-str ehr-json :key-fn keyword)]
      
      (is (= "patient" (:type ehr-data)))
      (is (= "example-ehr-system" (:ehr-system ehr-data)))
      (is (= "Doe" (get-in ehr-data [:data :name :family])))
      (is (= ["John"] (get-in ehr-data [:data :name :given])))
      (is (= "12345" (->> ehr-data
                          (:data)
                          (:identifiers)
                          (first)
                          (:value))))))))
