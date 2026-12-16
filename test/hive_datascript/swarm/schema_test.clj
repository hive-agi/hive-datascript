(ns hive-datascript.swarm.schema-test
  "The daemon entity names no editor: `:vessel-daemon/*` is canonical and the
   legacy `:emacs-daemon/*` attributes stay declared and migratable, so a row
   written before the rename is still valid and a reader of the old key still
   finds it."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [hive-datascript.swarm.schema :as schema]))

;; SPDX-License-Identifier: MIT

(deftest the-daemon-entity-is-vessel-neutral-test
  (testing "every canonical daemon attribute is declared"
    (doseq [k [:vessel-daemon/id :vessel-daemon/socket-name :vessel-daemon/pid
               :vessel-daemon/editorclient :vessel-daemon/status
               :vessel-daemon/started-at :vessel-daemon/heartbeat-at
               :vessel-daemon/error-message :vessel-daemon/error-count
               :vessel-daemon/lings :vessel-daemon/host :vessel-daemon/port
               :vessel-daemon/health-score]]
      (is (contains? schema/schema k) (str k " is not declared"))))
  (testing "no attribute names an editor except the deprecated legacy block"
    (let [names     (set (keys schema/schema))
          canonical (set (keys (apply dissoc schema/schema
                                      (keys schema/legacy-daemon-schema))))
          emacs-named? (fn [k] (some-> k namespace (str/includes? "emacs")))]
      (is (not-any? emacs-named? canonical))
      (is (every? names (keys schema/legacy-daemon-schema))
          "the legacy attributes stay declared, never dropped from a live DB"))))

(deftest daemon-attribute-renames-cover-both-spellings-test
  (testing "every legacy key has a canonical target, and every target is declared"
    (doseq [[legacy canonical] schema/daemon-attribute-renames]
      (is (contains? schema/legacy-daemon-schema legacy) (str legacy " not declared"))
      (is (contains? schema/schema canonical) (str canonical " not declared"))))
  (testing "the renames are a bijection onto the canonical set"
    (is (distinct? (vals schema/daemon-attribute-renames)))
    (is (= (set (map (comp keyword #(str "vessel-daemon/" %) name)
                     [:id :socket-name :pid :editorclient :status :started-at
                      :heartbeat-at :error-message :error-count :lings :host :port
                      :health-score]))
           (set (vals schema/daemon-attribute-renames))))))

(deftest rename-daemon-attrs-migrates-a-legacy-row-test
  (testing "a legacy row comes back under the canonical names"
    (is (= {:vessel-daemon/id "server"
            :vessel-daemon/status :active
            :vessel-daemon/lings #{"s-1"}}
           (schema/rename-daemon-attrs
            {:emacs-daemon/id "server"
             :emacs-daemon/status :active
             :emacs-daemon/lings #{"s-1"}}))))
  (testing "a row with no legacy key is unchanged (idempotent)"
    (let [row {:vessel-daemon/id "server" :vessel-daemon/status :active}]
      (is (= row (schema/rename-daemon-attrs row)))
      (is (= row (schema/rename-daemon-attrs (schema/rename-daemon-attrs row))))))
  (testing "a row carrying both spellings keeps the canonical value"
    (is (= {:vessel-daemon/id "new"}
           (schema/rename-daemon-attrs
            {:emacs-daemon/id "old" :vessel-daemon/id "new"})))))

(deftest claude-schema-is-unchanged-test
  (testing "the schema still validates a plain slave entity"
    (is (contains? schema/schema :slave/id))
    (is (= :db.unique/identity (get-in schema/schema [:slave/id :db/unique])))))
