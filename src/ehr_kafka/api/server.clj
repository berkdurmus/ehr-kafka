(ns ehr-kafka.api.server
  (:require [reitit.ring :as ring]
            [reitit.coercion.spec]
            [reitit.swagger :as swagger]
            [reitit.swagger-ui :as swagger-ui]
            [reitit.ring.coercion :as coercion]
            [reitit.ring.middleware.muuntaja :as muuntaja]
            [reitit.ring.middleware.exception :as exception]
            [reitit.ring.middleware.parameters :as parameters]
            [muuntaja.core :as m]
            [ring.adapter.jetty :as jetty]
            [clojure.tools.logging :as log]
            [ehr-kafka.api.handlers :as handlers]))

(defn app-routes
  "Define API routes using Reitit"
  [system]
  (ring/ring-handler
   (ring/router
    ["/api"
     ["/swagger.json"
      {:get {:no-doc true
             :swagger {:info {:title "EHR Interoperability API"
                              :description "API for FHIR-based EHR interoperability"
                              :version "1.0.0"}}
             :handler (swagger/create-swagger-handler)}}]
     
     ["/health"
      {:get {:summary "Health check endpoint"
             :handler (fn [_] {:status 200 :body {:status "ok"}})}}]
     
     ["/ehr"
      [""
       {:get {:summary "Get all EHR data"
              :handler (partial handlers/get-all-ehr-data system)}
        :post {:summary "Submit EHR data for conversion to FHIR"
               :handler (partial handlers/submit-ehr-data system)}}]
      ["/:id"
       {:get {:summary "Get EHR data by ID"
              :parameters {:path {:id string?}}
              :handler (partial handlers/get-ehr-data-by-id system)}}]]
     
     ["/fhir"
      [""
       {:get {:summary "Get all FHIR resources"
              :handler (partial handlers/get-all-fhir-resources system)}
        :post {:summary "Submit FHIR resource for conversion to EHR format"
               :handler (partial handlers/submit-fhir-resource system)}}]
      ["/:resource-type/:id"
       {:get {:summary "Get FHIR resource by type and ID"
              :parameters {:path {:resource-type string?
                                  :id string?}}
              :handler (partial handlers/get-fhir-resource system)}}]]]
    
    {:data {:coercion reitit.coercion.spec/coercion
            :muuntaja m/instance
            :middleware [swagger/swagger-feature
                        parameters/parameters-middleware
                        muuntaja/format-negotiate-middleware
                        muuntaja/format-response-middleware
                        exception/exception-middleware
                        muuntaja/format-request-middleware
                        coercion/coerce-request-middleware
                        coercion/coerce-response-middleware]}})
   
   (ring/routes
    (swagger-ui/create-swagger-ui-handler
     {:path "/api/docs"
      :config {:validatorUrl nil
               :operationsSorter "alpha"}})
    (ring/create-default-handler))))

(defn start-server
  "Start the HTTP server and add it to the system map"
  [system]
  (log/info "Starting API server on port" (get-in system [:server :port]))
  (let [app (app-routes system)
        port (get-in system [:server :port])
        server (jetty/run-jetty app {:port port :join? false})]
    (assoc-in system [:server :instance] server)))

(defn stop-server
  "Stop the HTTP server"
  [system]
  (when-let [server (get-in system [:server :instance])]
    (log/info "Stopping API server")
    (.stop server))
  (update-in system [:server] dissoc :instance))
