;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.metrics.gc-pauses-test
  (:require
   [app.main :as main]
   [app.metrics :as mtx]
   [app.metrics.gc-pauses :as gc]
   [clojure.test :as t]
   [integrant.core :as ig])
  (:import
   io.prometheus.client.CollectorRegistry
   java.util.concurrent.Executors))

(defrecord FakeSource [events handlers starts closed]
  gc/IPauseSource
  (enable-event [_ name]
    (swap! events conj name))

  (on-event [_ name handler]
    (swap! handlers assoc name handler))

  (start-source [_]
    (swap! starts inc))

  (close-source [_]
    (reset! closed true)))

(def ^:private event-reader
  {:gc-id :gc-id
   :name :name
   :millis :millis})

(defn- make-source
  []
  (->FakeSource (atom []) (atom {}) (atom 0) (atom false)))

(defn- make-metrics
  []
  (ig/init-key :app.metrics/metrics {:default main/default-metrics}))

(defn- sample-count
  [metrics gc-name]
  (.getSampleValue ^CollectorRegistry (mtx/get-registry metrics)
                   "penpot_jvm_gc_pause_milliseconds_count"
                   (into-array String ["gc"])
                   (into-array String [gc-name])))

(defn- sample-bucket
  [metrics gc-name le]
  (.getSampleValue ^CollectorRegistry (mtx/get-registry metrics)
                   "penpot_jvm_gc_pause_milliseconds_bucket"
                   (into-array String ["gc" "le"])
                   (into-array String [gc-name (str le)])))

(defn- start-listener
  [metrics source]
  (ig/init-key ::gc/listener
               {::mtx/metrics metrics
                ::gc/enabled true
                ::gc/source source
                ::gc/event-reader event-reader
                ::gc/sampler-fn
                (fn [_ _ _]
                  (Executors/newSingleThreadScheduledExecutor))}))

(defn- fire
  [source event-name event]
  ((get @(:handlers source) event-name) event))

(t/deftest known-gc-name-records-the-pause-immediately
  (let [state (atom (gc/new-state))]
    (gc/handle-collection state 1 "G1New")
    (t/is (= [["g1-new" 2.5]] (gc/handle-pause state 1 2.5 0)))
    (t/is (empty? (:pending @state)))))

(t/deftest pause-before-collection-is-emitted-with-the-kebab-case-name
  (let [state (atom (gc/new-state))]
    (t/is (empty? (gc/handle-pause state 7 1.25 0)))
    (t/is (= [["g1-old" 1.25]] (gc/handle-collection state 7 "G1Old")))
    (t/is (empty? (gc/expire-pending state 5000)))))

(t/deftest pending-pause-expires-once-with-the-unknown-label
  (let [state (atom (gc/new-state))]
    (gc/handle-pause state 3 4.0 0)
    (t/is (empty? (gc/expire-pending state 999)))
    (t/is (= [["unknown" 4.0]] (gc/expire-pending state 1001)))
    (t/is (empty? (gc/expire-pending state 2000)))))

(t/deftest pending-buffer-is-bounded
  (let [state (atom (gc/new-state))
        observations (vec (mapcat #(gc/handle-pause state % 1.0 0)
                                  (range 129)))]
    (t/is (= 1 (count observations)))
    (t/is (= "unknown" (ffirst observations)))
    (t/is (= 128 (count (:pending @state))))))

(t/deftest gc-name-cache-is-bounded
  (let [state (atom (gc/new-state))]
    (doseq [id (range 129)]
      (gc/handle-collection state id "G1New"))
    (t/is (= 128 (count (:names @state))))
    (t/is (empty? (gc/handle-pause state 0 1.0 0)))
    (t/is (= [["g1-new" 1.0]] (gc/handle-pause state 128 1.0 0)))))

(t/deftest disabled-listener-does-not-open-a-stream
  (let [source (make-source)
        metrics (make-metrics)
        component (ig/init-key ::gc/listener
                               {::mtx/metrics metrics
                                ::gc/enabled false
                                ::gc/source source})]
    (t/is (empty? @(:events source)))
    (t/is (zero? @(:starts source)))
    (t/is (nil? (ig/halt-key! ::gc/listener component)))))

(t/deftest enabled-listener-records-fractional-milliseconds-and-stops
  (let [source (make-source)
        metrics (make-metrics)
        component (start-listener metrics source)]
    (t/is (= #{"jdk.GCPhasePause" "jdk.GarbageCollection"}
             (set @(:events source))))
    (t/is (= 1 @(:starts source)))

    (fire source "jdk.GarbageCollection" {:gc-id 1 :name "ShenandoahG1"})
    (fire source "jdk.GCPhasePause" {:gc-id 1 :millis 0.75})

    (t/is (= 0.0 (sample-bucket metrics "shenandoah-g1" 0.5)))
    (t/is (= 1.0 (sample-bucket metrics "shenandoah-g1" 1.0)))

    (ig/halt-key! ::gc/listener component)
    (t/is @(:closed source))))

(t/deftest halting-flushes-pending-pauses-once
  (let [source (make-source)
        metrics (make-metrics)
        component (start-listener metrics source)]
    (fire source "jdk.GCPhasePause" {:gc-id 9 :millis 3.0})
    (ig/halt-key! ::gc/listener component)
    (t/is (= 1.0 (sample-count metrics "unknown")))))

(t/deftest a-bad-event-does-not-stop-later-observations
  (let [source (make-source)
        metrics (make-metrics)
        component (start-listener metrics source)]
    (fire source "jdk.GCPhasePause" {:gc-id 1})
    (fire source "jdk.GarbageCollection" {:gc-id 2 :name "G1New"})
    (fire source "jdk.GCPhasePause" {:gc-id 2 :millis 2.0})
    (t/is (= 1.0 (sample-count metrics "g1-new")))
    (ig/halt-key! ::gc/listener component)))
