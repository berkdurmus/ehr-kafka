(defproject ehr-kafka "0.1.0-SNAPSHOT"
  :description "FHIR-based Interoperability Platform for EHR systems"
  :url "https://github.com/your-username/ehr-kafka"
  :license {:name "EPL-2.0 OR GPL-2.0-or-later WITH Classpath-exception-2.0"
            :url "https://www.eclipse.org/legal/epl-2.0/"}
  :dependencies [[org.clojure/clojure "1.11.1"]
                 [org.clojure/data.json "2.4.0"]
                 [org.clojure/tools.logging "1.2.4"]
                 [org.apache.kafka/kafka-clients "3.4.0"]
                 [fundingcircle/jackdaw "0.9.8"] ; Clojure Kafka client
                 [cheshire "5.11.0"] ; JSON parsing
                 [clojure.java-time "1.2.0"] ; Date/time library
                 [http-kit "2.6.0"] ; HTTP client/server
                 [metosin/reitit "0.6.0"] ; API routing
                 [ring/ring-core "1.9.6"]
                 [ring/ring-jetty-adapter "1.9.6"]
                 [ca.uhn.hapi.fhir/hapi-fhir-base "6.4.0"]
                 [ca.uhn.hapi.fhir/hapi-fhir-structures-r4 "6.4.0"]]
  :main ^:skip-aot ehr-kafka.core
  :target-path "target/%s"
  :profiles {:uberjar {:aot :all
                       :jvm-opts ["-Dclojure.compiler.direct-linking=true"]}
             :dev {:dependencies [[ring/ring-mock "0.4.0"]]}})
