"""Multi-way recall (TF-IDF cosine + tag overlap + LOO popularity) and NumPy L2 LR ranker.

Stores its catalog (`items`) and user-level split interactions (`user_interactions`) inside
the shared OpsDatabase SQLite WAL store. Popularity features strictly use training users
only, with leave-one-user-out (LOO) self-label subtraction on training rows to eliminate
target leakage.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
import json
import math
import random
import re
import threading
import time
from typing import Any, Sequence

import numpy as np

from .db import OpsDatabase

TOKEN_PATTERN = re.compile(r"[a-z0-9_+#.-]+|[\u4e00-\u9fff]+")
CITIES = ("北京", "上海", "深圳", "杭州", "武汉", "成都")
SENIORITY_LEVELS = ("junior", "mid", "senior")
FEATURE_NAMES = (
    "tfidf_cosine",
    "tag_jaccard",
    "city_match",
    "seniority_fit",
    "popularity",
    "domain_hit",
)

DOMAIN_SPECS: dict[str, dict[str, list[str]]] = {
    "data_eng": {
        "titles": ["数据仓库工程师", "实时数仓开发", "大数据平台工程师", "ETL开发工程师"],
        "skills": ["hive", "spark", "flink", "kafka", "clickhouse", "sql", "etl", "scd2", "datax", "数仓", "拉链表"],
    },
    "backend": {
        "titles": ["后端开发工程师", "微服务开发", "Java/Go平台开发", "API架构工程师"],
        "skills": ["java", "spring", "go", "redis", "mysql", "grpc", "rocketmq", "docker", "微服务", "并发"],
    },
    "ai_llm": {
        "titles": ["LLM应用工程师", "RAG智能体开发", "机器学习工程师", "NLP算法工程师"],
        "skills": ["python", "pytorch", "rag", "llm", "agent", "tfidf", "embedding", "qlora", "微调", "推荐"],
    },
    "frontend": {
        "titles": ["前端开发工程师", "React全栈开发", "多端应用开发", "可视化前端"],
        "skills": ["react", "typescript", "vue", "vite", "flutter", "zustand", "echarts", "css", "前端", "多端"],
    },
    "devops": {
        "titles": ["云原生运维工程师", "SRE稳定性工程师", "DevOps平台开发", "容器平台工程师"],
        "skills": ["kubernetes", "helm", "jenkins", "harbor", "linux", "prometheus", "terraform", "nginx", "容器", "运维"],
    },
    "robotics": {
        "titles": ["ROS2机器人工程师", "导航规划开发", "嵌入式视觉开发", "自主巡检系统"],
        "skills": ["ros2", "nav2", "slam", "tf2", "gazebo", "opencv", "cpp", "urdf", "机器人", "激光雷达"],
    },
}


@dataclass(frozen=True)
class JobItem:
    item_id: str
    title: str
    domain: str
    city: str
    seniority: str
    tags: tuple[str, ...]
    text: str


@dataclass(frozen=True)
class UserProfile:
    user_id: str
    preferred_domains: tuple[str, ...]
    city: str
    seniority: str
    skills: tuple[str, ...]
    query_text: str
    split: str = "train"


@dataclass(frozen=True)
class Interaction:
    user_id: str
    item_id: str
    label: int


def tokenize_text(text: str) -> list[str]:
    tokens: list[str] = []
    for match in TOKEN_PATTERN.findall(text.lower()):
        if re.fullmatch(r"[\u4e00-\u9fff]+", match):
            if len(match) <= 2:
                tokens.append(match)
            else:
                tokens.extend(match[i : i + 2] for i in range(len(match) - 1))
        else:
            tokens.append(match)
    return tokens


class TfidfVectorizerLite:
    """Minimal NumPy TF-IDF vectorizer with smooth IDF and L2 row normalization."""

    def __init__(self) -> None:
        self.vocab_: dict[str, int] = {}
        self.idf_: np.ndarray = np.empty(0, dtype=np.float64)

    def fit(self, corpus: Sequence[str]) -> "TfidfVectorizerLite":
        n_docs = len(corpus)
        if n_docs == 0:
            raise ValueError("Cannot fit TF-IDF vectorizer on an empty corpus")
        df: Counter[str] = Counter()
        for doc in corpus:
            for term in set(tokenize_text(doc)):
                df[term] += 1
        sorted_terms = sorted(df.keys())
        self.vocab_ = {term: idx for idx, term in enumerate(sorted_terms)}
        self.idf_ = np.array(
            [math.log((1.0 + n_docs) / (1.0 + df[term])) + 1.0 for term in sorted_terms],
            dtype=np.float64,
        )
        return self

    def transform(self, documents: Sequence[str]) -> np.ndarray:
        if not self.vocab_:
            raise ValueError("Vectorizer must be fitted before transform")
        mat = np.zeros((len(documents), len(self.vocab_)), dtype=np.float64)
        for row_idx, doc in enumerate(documents):
            counts = Counter(tokenize_text(doc))
            for term, cnt in counts.items():
                col_idx = self.vocab_.get(term)
                if col_idx is not None:
                    mat[row_idx, col_idx] = (1.0 + math.log(cnt)) * self.idf_[col_idx]
            norm = float(np.linalg.norm(mat[row_idx]))
            if norm > 0.0:
                mat[row_idx] /= norm
        return mat

    def fit_transform(self, corpus: Sequence[str]) -> np.ndarray:
        return self.fit(corpus).transform(corpus)


def cosine_similarity_matrix(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    a_norm = np.linalg.norm(a, axis=1, keepdims=True)
    b_norm = np.linalg.norm(b, axis=1, keepdims=True)
    a_safe = np.divide(a, a_norm, out=np.zeros_like(a, dtype=np.float64), where=a_norm > 0.0)
    b_safe = np.divide(b, b_norm, out=np.zeros_like(b, dtype=np.float64), where=b_norm > 0.0)
    return a_safe @ b_safe.T


def _sigmoid(z: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(z, -35.0, 35.0)))


class LogisticRegressionL2:
    """Binary Logistic Regression trained by L2-regularized full-batch gradient descent."""

    def __init__(
        self,
        learning_rate: float = 0.25,
        l2_reg: float = 0.5,
        epochs: int = 350,
    ) -> None:
        self.learning_rate = learning_rate
        self.l2_reg = l2_reg
        self.epochs = epochs
        self.weights_: np.ndarray = np.empty(0, dtype=np.float64)
        self.bias_: float = 0.0
        self.feature_mean_: np.ndarray = np.empty(0, dtype=np.float64)
        self.feature_std_: np.ndarray = np.empty(0, dtype=np.float64)
        self.loss_history: list[float] = []

    def _standardize_fit(self, x: np.ndarray) -> np.ndarray:
        self.feature_mean_ = np.mean(x, axis=0)
        std = np.std(x, axis=0)
        self.feature_std_ = np.where(std > 1e-8, std, 1.0)
        return (x - self.feature_mean_) / self.feature_std_

    def _standardize_apply(self, x: np.ndarray) -> np.ndarray:
        return (x - self.feature_mean_) / self.feature_std_

    def fit(self, x: np.ndarray, y: np.ndarray) -> "LogisticRegressionL2":
        x_arr = np.asarray(x, dtype=np.float64)
        y_arr = np.asarray(y, dtype=np.float64)
        if x_arr.ndim != 2 or len(x_arr) != len(y_arr):
            raise ValueError("Invalid feature matrix or label vector shape")
        x_std = self._standardize_fit(x_arr)
        n_samples, n_features = x_std.shape
        self.weights_ = np.zeros(n_features, dtype=np.float64)
        self.bias_ = 0.0
        self.loss_history = []
        eps = 1e-12
        for _ in range(self.epochs):
            probs = _sigmoid(x_std @ self.weights_ + self.bias_)
            probs_safe = np.clip(probs, eps, 1.0 - eps)
            bce = -np.mean(y_arr * np.log(probs_safe) + (1.0 - y_arr) * np.log(1.0 - probs_safe))
            reg = 0.5 * (self.l2_reg / n_samples) * float(np.dot(self.weights_, self.weights_))
            self.loss_history.append(float(bce + reg))
            err = probs - y_arr
            grad_w = (x_std.T @ err) / n_samples + (self.l2_reg / n_samples) * self.weights_
            grad_b = float(np.mean(err))
            self.weights_ -= self.learning_rate * grad_w
            self.bias_ -= self.learning_rate * grad_b
        return self

    def predict_proba(self, x: np.ndarray) -> np.ndarray:
        x_std = self._standardize_apply(np.asarray(x, dtype=np.float64))
        return _sigmoid(x_std @ self.weights_ + self.bias_)


def compute_roc_auc(y_true: Sequence[int], y_score: Sequence[float]) -> float:
    labels = np.asarray(y_true, dtype=np.int64)
    scores = np.asarray(y_score, dtype=np.float64)
    n_pos = int(np.sum(labels == 1))
    n_neg = int(np.sum(labels == 0))
    if n_pos == 0 or n_neg == 0:
        raise ValueError("ROC-AUC requires both positive and negative labels")
    order = np.argsort(scores, kind="mergesort")
    sorted_scores = scores[order]
    ranks = np.empty(len(scores), dtype=np.float64)
    i = 0
    while i < len(sorted_scores):
        j = i
        while j + 1 < len(sorted_scores) and sorted_scores[j + 1] == sorted_scores[i]:
            j += 1
        ranks[order[i : j + 1]] = 0.5 * (i + j) + 1.0
        i = j + 1
    pos_rank_sum = float(np.sum(ranks[labels == 1]))
    return float((pos_rank_sum - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg))


def precision_at_k(ranked_labels: Sequence[int], k: int) -> float:
    if k <= 0:
        return 0.0
    return sum(ranked_labels[:k]) / float(k)


def recall_at_k(ranked_labels: Sequence[int], total_positives: int, k: int) -> float:
    if total_positives <= 0 or k <= 0:
        return 0.0
    return sum(ranked_labels[:k]) / float(total_positives)


def ndcg_at_k(ranked_labels: Sequence[int], k: int) -> float:
    if k <= 0:
        return 0.0
    top = ranked_labels[:k]
    dcg = sum(rel / math.log2(idx + 2.0) for idx, rel in enumerate(top))
    ideal_top = sorted(ranked_labels, reverse=True)[:k]
    idcg = sum(rel / math.log2(idx + 2.0) for idx, rel in enumerate(ideal_top))
    return 0.0 if idcg == 0.0 else dcg / idcg


def _jaccard(a: set[str], b: set[str]) -> float:
    if not a and not b:
        return 0.0
    return len(a & b) / float(len(a | b))


def _seniority_score(user_sen: str, item_sen: str) -> float:
    u_sen = user_sen if user_sen in SENIORITY_LEVELS else "mid"
    i_sen = item_sen if item_sen in SENIORITY_LEVELS else "mid"
    return 1.0 - abs(SENIORITY_LEVELS.index(u_sen) - SENIORITY_LEVELS.index(i_sen)) / 2.0


def _build_pair_features(
    user: UserProfile,
    item: JobItem,
    tfidf_cos: float,
    pop_norm: float,
) -> list[float]:
    tag_jac = _jaccard(set(user.skills), set(item.tags))
    city_match = 1.0 if user.city == item.city else 0.0
    sen_score = _seniority_score(user.seniority, item.seniority)
    domain_hit = 1.0 if item.domain in user.preferred_domains else 0.0
    return [tfidf_cos, tag_jac, city_match, sen_score, pop_norm, domain_hit]


def multi_way_recall(
    user: UserProfile,
    items: Sequence[JobItem],
    sim_row: np.ndarray,
    popularity_scores: np.ndarray,
    per_channel_k: int = 12,
) -> tuple[list[int], dict[int, list[str]], dict[str, int]]:
    """Combine content (TF-IDF cosine), popularity, and tag-overlap recall channels."""
    u_skills = set(user.skills)
    tag_scores = np.array(
        [_jaccard(u_skills, set(item.tags)) for item in items],
        dtype=np.float64,
    )
    content_top = np.argsort(-sim_row, kind="mergesort")[:per_channel_k].tolist()
    pop_top = np.argsort(-popularity_scores, kind="mergesort")[:per_channel_k].tolist()
    tag_top = np.argsort(-tag_scores, kind="mergesort")[:per_channel_k].tolist()

    union: dict[int, set[str]] = defaultdict(set)
    for idx in content_top:
        union[int(idx)].add("tfidf_cosine")
    for idx in pop_top:
        union[int(idx)].add("popularity")
    for idx in tag_top:
        union[int(idx)].add("tag_overlap")

    merged = sorted(union.keys())
    channels_by_idx = {idx: sorted(union[idx]) for idx in merged}
    channel_counts = {
        "tfidf_cosine": len(content_top),
        "popularity": len(pop_top),
        "tag_overlap": len(tag_top),
        "union": len(merged),
    }
    return merged, channels_by_idx, channel_counts


def generate_synthetic_dataset(
    seed: int = 42,
    num_users: int = 120,
    num_items: int = 80,
) -> tuple[list[UserProfile], list[JobItem], list[Interaction]]:
    rng = random.Random(seed)
    domain_names = sorted(DOMAIN_SPECS.keys())

    items: list[JobItem] = []
    for idx in range(num_items):
        domain = domain_names[idx % len(domain_names)]
        spec = DOMAIN_SPECS[domain]
        title = rng.choice(spec["titles"])
        city = rng.choice(CITIES)
        seniority = rng.choice(SENIORITY_LEVELS)
        primary_tags = rng.sample(spec["skills"], k=4)
        cross_domain = rng.choice([d for d in domain_names if d != domain])
        cross_tag = rng.choice(DOMAIN_SPECS[cross_domain]["skills"])
        tags = tuple(dict.fromkeys([*primary_tags, cross_tag]))
        text = f"{title} {domain} {city} {seniority} " + " ".join(tags)
        items.append(
            JobItem(
                item_id=f"ITEM-{idx + 1:03d}",
                title=title,
                domain=domain,
                city=city,
                seniority=seniority,
                tags=tags,
                text=text,
            )
        )

    split_rng = random.Random(seed + 101)
    user_indices = list(range(num_users))
    split_rng.shuffle(user_indices)
    split_at = int(len(user_indices) * 0.7)
    train_set = set(user_indices[:split_at])

    users: list[UserProfile] = []
    for idx in range(num_users):
        primary = domain_names[idx % len(domain_names)]
        want_secondary = rng.random() < 0.35
        if want_secondary:
            secondary = rng.choice([d for d in domain_names if d != primary])
            pref_domains = (primary, secondary)
            skills = rng.sample(DOMAIN_SPECS[primary]["skills"], k=4) + rng.sample(
                DOMAIN_SPECS[secondary]["skills"], k=2
            )
        else:
            pref_domains = (primary,)
            skills = rng.sample(DOMAIN_SPECS[primary]["skills"], k=5)
        city = rng.choice(CITIES)
        seniority = rng.choice(SENIORITY_LEVELS)
        query_text = f"{city} {seniority} " + " ".join(skills)
        users.append(
            UserProfile(
                user_id=f"USR-{idx + 1:03d}",
                preferred_domains=pref_domains,
                city=city,
                seniority=seniority,
                skills=tuple(dict.fromkeys(skills)),
                query_text=query_text,
                split="train" if idx in train_set else "test",
            )
        )

    interactions: list[Interaction] = []
    for user in users:
        u_skills = set(user.skills)
        for item in items:
            domain_hit = 1.0 if item.domain in user.preferred_domains else 0.0
            tag_jac = _jaccard(u_skills, set(item.tags))
            city_hit = 1.0 if item.city == user.city else 0.0
            sen_fit = _seniority_score(user.seniority, item.seniority)
            logit = -2.85 + 2.4 * domain_hit + 3.2 * tag_jac + 0.85 * city_hit + 0.7 * sen_fit
            logit += rng.gauss(0.0, 0.85)
            prob = 1.0 / (1.0 + math.exp(-max(-20.0, min(20.0, logit))))
            label = 1 if rng.random() < prob else 0
            interactions.append(Interaction(user_id=user.user_id, item_id=item.item_id, label=label))

    return users, items, interactions


class RecommenderService:
    """SQLite-backed multi-way recall + L2 Logistic Regression recommender service."""

    def __init__(
        self,
        db: OpsDatabase,
        *,
        seed: int = 42,
        num_users: int = 120,
        num_items: int = 80,
        per_channel_k: int = 12,
        learning_rate: float = 0.25,
        l2_reg: float = 0.5,
        epochs: int = 350,
    ) -> None:
        self.db = db
        self.seed = seed
        self.num_users = num_users
        self.num_items = num_items
        self.per_channel_k = per_channel_k
        self.learning_rate = learning_rate
        self.l2_reg = l2_reg
        self.epochs = epochs
        self._lock = threading.RLock()
        self._trained = False
        self._items: list[JobItem] = []
        self._users: list[UserProfile] = []
        self._user_by_id: dict[str, UserProfile] = {}
        self._item_index: dict[str, int] = {}
        self._label_matrix: np.ndarray = np.empty((0, 0), dtype=np.int64)
        self._vectorizer = TfidfVectorizerLite()
        self._item_tfidf: np.ndarray = np.empty((0, 0), dtype=np.float64)
        self._pop_norm: np.ndarray = np.empty(0, dtype=np.float64)
        self._model = LogisticRegressionL2(
            learning_rate=learning_rate, l2_reg=l2_reg, epochs=epochs
        )
        self._train_user_ids: list[int] = []
        self._test_user_ids: list[int] = []
        self._last_eval: dict[str, Any] | None = None

    def ensure_seeded(self) -> int:
        """Seed `items` and `user_interactions` deterministically into OpsDatabase if empty."""
        with self.db.lock:
            item_cnt = int(self.db.conn.execute("SELECT COUNT(*) FROM items").fetchone()[0])
            inter_cnt = int(
                self.db.conn.execute("SELECT COUNT(*) FROM user_interactions").fetchone()[0]
            )
        if item_cnt > 0 and inter_cnt > 0:
            return item_cnt

        users, items, interactions = generate_synthetic_dataset(
            seed=self.seed, num_users=self.num_users, num_items=self.num_items
        )
        user_map = {u.user_id: u for u in users}
        ts = time.time()
        with self.db.transaction() as conn:
            conn.executemany(
                """
                INSERT OR IGNORE INTO items
                    (item_id, title, domain, city, seniority, tags_json, text, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        it.item_id,
                        it.title,
                        it.domain,
                        it.city,
                        it.seniority,
                        json.dumps(list(it.tags), ensure_ascii=False),
                        it.text,
                        ts,
                    )
                    for it in items
                ],
            )
            conn.executemany(
                """
                INSERT OR IGNORE INTO user_interactions
                    (user_id, item_id, label, split, preferred_domains_json,
                     user_city, user_seniority, user_skills_json, query_text, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        inter.user_id,
                        inter.item_id,
                        int(inter.label),
                        user_map[inter.user_id].split,
                        json.dumps(list(user_map[inter.user_id].preferred_domains), ensure_ascii=False),
                        user_map[inter.user_id].city,
                        user_map[inter.user_id].seniority,
                        json.dumps(list(user_map[inter.user_id].skills), ensure_ascii=False),
                        user_map[inter.user_id].query_text,
                        ts,
                    )
                    for inter in interactions
                ],
            )
        with self._lock:
            self._trained = False
        return len(items)

    def _load_from_db(self) -> tuple[list[UserProfile], list[JobItem], np.ndarray]:
        self.ensure_seeded()
        with self.db.lock:
            item_rows = self.db.conn.execute(
                "SELECT item_id, title, domain, city, seniority, tags_json, text FROM items ORDER BY item_id"
            ).fetchall()
            inter_rows = self.db.conn.execute(
                """
                SELECT user_id, item_id, label, split, preferred_domains_json,
                       user_city, user_seniority, user_skills_json, query_text
                FROM user_interactions
                ORDER BY user_id, item_id
                """
            ).fetchall()

        items = [
            JobItem(
                item_id=r["item_id"],
                title=r["title"],
                domain=r["domain"],
                city=r["city"],
                seniority=r["seniority"],
                tags=tuple(json.loads(r["tags_json"])),
                text=r["text"],
            )
            for r in item_rows
        ]
        item_index = {it.item_id: idx for idx, it in enumerate(items)}

        users_dict: dict[str, UserProfile] = {}
        for r in inter_rows:
            uid = r["user_id"]
            if uid not in users_dict:
                users_dict[uid] = UserProfile(
                    user_id=uid,
                    preferred_domains=tuple(json.loads(r["preferred_domains_json"])),
                    city=r["user_city"],
                    seniority=r["user_seniority"],
                    skills=tuple(json.loads(r["user_skills_json"])),
                    query_text=r["query_text"],
                    split=r["split"],
                )
        users = [users_dict[uid] for uid in sorted(users_dict.keys())]
        user_index = {u.user_id: idx for idx, u in enumerate(users)}
        label_matrix = np.zeros((len(users), len(items)), dtype=np.int64)
        for r in inter_rows:
            label_matrix[user_index[r["user_id"]], item_index[r["item_id"]]] = int(r["label"])
        return users, items, label_matrix

    def train_and_evaluate(self, *, top_k: int = 5, force: bool = False) -> dict[str, Any]:
        with self._lock:
            if self._trained and self._last_eval is not None and not force and self._last_eval["metrics"]["k"] == top_k:
                return self._last_eval

            users, items, label_matrix = self._load_from_db()
            train_user_ids = [idx for idx, u in enumerate(users) if u.split == "train"]
            test_user_ids = [idx for idx, u in enumerate(users) if u.split == "test"]
            if not train_user_ids or not test_user_ids:
                raise ValueError("Dataset must contain both train and test users")

            vectorizer = TfidfVectorizerLite()
            item_tfidf = vectorizer.fit_transform([it.text for it in items])
            user_tfidf = vectorizer.transform([u.query_text for u in users])
            sim_matrix = cosine_similarity_matrix(user_tfidf, item_tfidf)

            # Train-only popularity prior with leave-one-user-out (LOO) self-label subtraction.
            train_pos_counts = np.sum(label_matrix[train_user_ids], axis=0).astype(np.float64)
            pop_norm = train_pos_counts / float(max(1, len(train_user_ids)))
            loo_denom = float(max(1, len(train_user_ids) - 1))

            x_train: list[list[float]] = []
            y_train: list[int] = []
            for u_idx in train_user_ids:
                user = users[u_idx]
                for i_idx, item in enumerate(items):
                    own_label = int(label_matrix[u_idx, i_idx])
                    loo_pop = (float(train_pos_counts[i_idx]) - own_label) / loo_denom
                    x_train.append(
                        _build_pair_features(user, item, float(sim_matrix[u_idx, i_idx]), loo_pop)
                    )
                    y_train.append(own_label)

            model = LogisticRegressionL2(
                learning_rate=self.learning_rate,
                l2_reg=self.l2_reg,
                epochs=self.epochs,
            )
            model.fit(np.array(x_train, dtype=np.float64), np.array(y_train, dtype=np.int64))

            # Full-pair evaluation strictly on unseen test users.
            x_test: list[list[float]] = []
            y_test: list[int] = []
            tfidf_test: list[float] = []
            pop_test: list[float] = []
            for u_idx in test_user_ids:
                user = users[u_idx]
                for i_idx, item in enumerate(items):
                    cos_val = float(sim_matrix[u_idx, i_idx])
                    pop_val = float(pop_norm[i_idx])
                    x_test.append(_build_pair_features(user, item, cos_val, pop_val))
                    y_test.append(int(label_matrix[u_idx, i_idx]))
                    tfidf_test.append(cos_val)
                    pop_test.append(pop_val)

            lr_scores = model.predict_proba(np.array(x_test, dtype=np.float64))
            auc_lr = compute_roc_auc(y_test, lr_scores)
            auc_tfidf = compute_roc_auc(y_test, tfidf_test)
            auc_pop = compute_roc_auc(y_test, pop_test)

            # Multi-way recall + Top-K metrics on unseen test users.
            recall_cov: list[float] = []
            pool_sizes: list[int] = []
            lr_p, lr_r, lr_ndcg = [], [], []
            tfidf_p, tfidf_r, tfidf_ndcg = [], [], []
            pop_p, pop_r, pop_ndcg = [], [], []

            for u_idx in test_user_ids:
                user = users[u_idx]
                total_pos = int(np.sum(label_matrix[u_idx]))
                if total_pos == 0:
                    continue
                cands, _, ch_counts = multi_way_recall(
                    user, items, sim_matrix[u_idx], pop_norm, per_channel_k=self.per_channel_k
                )
                pool_sizes.append(ch_counts["union"])
                cand_labels = [int(label_matrix[u_idx, i_idx]) for i_idx in cands]
                recall_cov.append(sum(cand_labels) / float(total_pos))

                cand_feats = np.array(
                    [
                        _build_pair_features(
                            user, items[i_idx], float(sim_matrix[u_idx, i_idx]), float(pop_norm[i_idx])
                        )
                        for i_idx in cands
                    ],
                    dtype=np.float64,
                )
                c_lr = model.predict_proba(cand_feats)
                c_tf = np.array([float(sim_matrix[u_idx, i_idx]) for i_idx in cands])
                c_pop = np.array([float(pop_norm[i_idx]) for i_idx in cands])

                lr_ranked = [cand_labels[int(i)] for i in np.argsort(-c_lr, kind="mergesort")]
                tf_ranked = [cand_labels[int(i)] for i in np.argsort(-c_tf, kind="mergesort")]
                pop_ranked = [cand_labels[int(i)] for i in np.argsort(-c_pop, kind="mergesort")]

                lr_p.append(precision_at_k(lr_ranked, top_k))
                lr_r.append(recall_at_k(lr_ranked, total_pos, top_k))
                lr_ndcg.append(ndcg_at_k(lr_ranked, top_k))

                tfidf_p.append(precision_at_k(tf_ranked, top_k))
                tfidf_r.append(recall_at_k(tf_ranked, total_pos, top_k))
                tfidf_ndcg.append(ndcg_at_k(tf_ranked, top_k))

                pop_p.append(precision_at_k(pop_ranked, top_k))
                pop_r.append(recall_at_k(pop_ranked, total_pos, top_k))
                pop_ndcg.append(ndcg_at_k(pop_ranked, top_k))

            def _mean(vals: Sequence[float]) -> float:
                return round(float(sum(vals) / len(vals)), 4) if vals else 0.0

            self._items = items
            self._users = users
            self._user_by_id = {u.user_id: u for u in users}
            self._item_index = {it.item_id: idx for idx, it in enumerate(items)}
            self._label_matrix = label_matrix
            self._vectorizer = vectorizer
            self._item_tfidf = item_tfidf
            self._pop_norm = pop_norm
            self._model = model
            self._train_user_ids = train_user_ids
            self._test_user_ids = test_user_ids
            self._trained = True

            weights = {name: round(float(w), 4) for name, w in zip(FEATURE_NAMES, model.weights_)}
            sample_user = users[test_user_ids[0]]
            sample_rec = self.recommend(user_id=sample_user.user_id, top_k=3)

            self._last_eval = {
                "dataset": {
                    "num_users": len(users),
                    "num_items": len(items),
                    "train_users": len(train_user_ids),
                    "test_users": len(test_user_ids),
                    "positive_rate_test": round(float(np.mean(y_test)), 4),
                    "vocab_size": len(vectorizer.vocab_),
                    "leakage_guard": "user_level_70_30_split + train_only_popularity + LOO_self_label_subtraction",
                },
                "recall": {
                    "per_channel_k": self.per_channel_k,
                    "avg_candidate_pool_size": _mean(pool_sizes),
                    "recall_coverage": _mean(recall_cov),
                },
                "lr_training": {
                    "epochs": self.epochs,
                    "learning_rate": self.learning_rate,
                    "l2_reg": self.l2_reg,
                    "initial_loss": round(model.loss_history[0], 4),
                    "final_loss": round(model.loss_history[-1], 4),
                    "weights": weights,
                    "bias": round(model.bias_, 4),
                },
                "metrics": {
                    "k": top_k,
                    "lr_ranker": {
                        "auc": round(auc_lr, 4),
                        f"precision@{top_k}": _mean(lr_p),
                        f"recall@{top_k}": _mean(lr_r),
                        f"ndcg@{top_k}": _mean(lr_ndcg),
                    },
                    "tfidf_baseline": {
                        "auc": round(auc_tfidf, 4),
                        f"precision@{top_k}": _mean(tfidf_p),
                        f"recall@{top_k}": _mean(tfidf_r),
                        f"ndcg@{top_k}": _mean(tfidf_ndcg),
                    },
                    "popularity_baseline": {
                        "auc": round(auc_pop, 4),
                        f"precision@{top_k}": _mean(pop_p),
                        f"recall@{top_k}": _mean(pop_r),
                        f"ndcg@{top_k}": _mean(pop_ndcg),
                    },
                },
                "sample_user": {
                    "user_id": sample_user.user_id,
                    "preferred_domains": list(sample_user.preferred_domains),
                    "city": sample_user.city,
                    "skills": list(sample_user.skills),
                    "top3": sample_rec["recommendations"],
                },
            }
            return self._last_eval

    def recommend(
        self,
        *,
        user_id: str | None = None,
        skills: Sequence[str] | None = None,
        city: str | None = None,
        seniority: str = "mid",
        preferred_domains: Sequence[str] | None = None,
        query_text: str | None = None,
        top_k: int = 5,
    ) -> dict[str, Any]:
        with self._lock:
            if not self._trained:
                self.train_and_evaluate(top_k=5)

            k = max(1, min(int(top_k), len(self._items)))
            known_label_row: np.ndarray | None = None

            if user_id and user_id in self._user_by_id:
                profile = self._user_by_id[user_id]
                u_idx = next(i for i, u in enumerate(self._users) if u.user_id == user_id)
                known_label_row = self._label_matrix[u_idx]
            else:
                parsed_skills = [s.strip().lower() for s in (skills or ()) if s.strip()]
                if not parsed_skills and query_text:
                    parsed_skills = tokenize_text(query_text)
                if not parsed_skills:
                    parsed_skills = ["python", "kafka", "flink", "sql", "scd2"]
                inferred_domains = tuple(preferred_domains) if preferred_domains else self._infer_domains(parsed_skills)
                q_text = query_text.strip() if query_text and query_text.strip() else f"{city or '上海'} {seniority} " + " ".join(parsed_skills)
                profile = UserProfile(
                    user_id=user_id or "AD_HOC",
                    preferred_domains=inferred_domains,
                    city=city or "上海",
                    seniority=seniority if seniority in SENIORITY_LEVELS else "mid",
                    skills=tuple(dict.fromkeys(parsed_skills)),
                    query_text=q_text,
                    split="test",
                )

            u_vec = self._vectorizer.transform([profile.query_text])
            sim_row = cosine_similarity_matrix(u_vec, self._item_tfidf)[0]
            cands, channels_by_idx, ch_counts = multi_way_recall(
                profile, self._items, sim_row, self._pop_norm, per_channel_k=self.per_channel_k
            )
            cand_feats = np.array(
                [
                    _build_pair_features(
                        profile, self._items[i_idx], float(sim_row[i_idx]), float(self._pop_norm[i_idx])
                    )
                    for i_idx in cands
                ],
                dtype=np.float64,
            )
            scores = self._model.predict_proba(cand_feats)
            order = np.argsort(-scores, kind="mergesort")[:k]

            recs: list[dict[str, Any]] = []
            for pos in order:
                cand_idx = cands[int(pos)]
                item = self._items[cand_idx]
                entry: dict[str, Any] = {
                    "item_id": item.item_id,
                    "title": item.title,
                    "domain": item.domain,
                    "city": item.city,
                    "seniority": item.seniority,
                    "tags": list(item.tags),
                    "score": round(float(scores[int(pos)]), 4),
                    "tfidf_cosine": round(float(sim_row[cand_idx]), 4),
                    "recall_channels": channels_by_idx[cand_idx],
                }
                if known_label_row is not None:
                    entry["label"] = int(known_label_row[cand_idx])
                recs.append(entry)

            return {
                "profile": {
                    "user_id": profile.user_id,
                    "split": profile.split,
                    "preferred_domains": list(profile.preferred_domains),
                    "city": profile.city,
                    "seniority": profile.seniority,
                    "skills": list(profile.skills),
                },
                "recall_stats": ch_counts,
                "recommendations": recs,
            }

    @staticmethod
    def _infer_domains(skills: Sequence[str]) -> tuple[str, ...]:
        skill_set = set(s.lower() for s in skills)
        scored: list[tuple[int, str]] = []
        for domain, spec in DOMAIN_SPECS.items():
            hits = sum(1 for tok in spec["skills"] if tok in skill_set)
            if hits > 0:
                scored.append((hits, domain))
        scored.sort(reverse=True)
        if not scored:
            return ("data_eng",)
        return tuple(d for _, d in scored[:2])

    def list_sample_users(self, limit: int = 20) -> list[dict[str, Any]]:
        self.ensure_seeded()
        with self.db.lock:
            rows = self.db.conn.execute(
                """
                SELECT DISTINCT user_id, split, user_city, user_seniority, preferred_domains_json
                FROM user_interactions
                WHERE split = 'test'
                ORDER BY user_id
                LIMIT ?
                """,
                (max(1, min(int(limit), 50)),),
            ).fetchall()
        return [
            {
                "user_id": r["user_id"],
                "split": r["split"],
                "city": r["user_city"],
                "seniority": r["user_seniority"],
                "preferred_domains": json.loads(r["preferred_domains_json"]),
            }
            for r in rows
        ]
