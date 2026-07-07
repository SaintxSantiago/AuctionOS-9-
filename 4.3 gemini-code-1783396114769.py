"""
AuctionOS v4.2 - Production-Grade Master Institutional Auction Context Engine
Pipeline: VPE -> AcceptanceEngine -> AuctionClassificationEngine -> Observer -> PlaybookLibrary -> Execution
"""

from __future__ import annotations
import logging
import json
import uuid
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import List, Dict, Optional, Tuple, Set, Any

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(name)s: %(message)s')
logger = logging.getLogger("AuctionOS_V4_2")

# ==============================================================================
# 1. CORE ARCHITECTURAL ENUMS (DECOUPLED STATES & TOPOLOGIES)
# ==============================================================================
class AuctionClassification(Enum):
    UNCLASSIFIED = "UNCLASSIFIED"
    OPENING_ROTATION = "OPENING_ROTATION"
    DOUBLE_DISTRIBUTION = "DOUBLE_DISTRIBUTION"
    BALANCED_AUCTION = "BALANCED_AUCTION"

class InternalAuctionState(Enum):
    OBSERVING = "OBSERVING"
    TESTING_ACCEPTANCE = "TESTING_ACCEPTANCE"
    ROTATION_UNDERWAY = "ROTATION_UNDERWAY"
    ROTATION_COMPLETE = "ROTATION_COMPLETE"
    STRUCTURAL_INVALIDATION = "STRUCTURAL_INVALIDATION"

class DistributionType(Enum):
    UPPER = "UPPER"
    LOWER = "LOWER"
    SINGLE = "SINGLE"

class AcceptanceBehaviorState(Enum):
    OUTSIDE = "OUTSIDE"
    ENTERED = "ENTERED"
    TESTING = "TESTING"
    BUSINESS_DEVELOPING = "BUSINESS_DEVELOPING"
    ACCEPTED = "ACCEPTED"
    FAILED = "FAILED"
    REJECTED = "REJECTED"

class RotationalIntent(Enum):
    RESPONSIVE = "RESPONSIVE"   
    INITIATIVE = "INITIATIVE"   
    UNKNOWN = "UNKNOWN"

class OrderStatus(Enum):
    UNSENT = "UNSENT"
    SUBMITTED = "SUBMITTED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"

class LivePositionState(Enum):
    UNINITIALIZED = "UNINITIALIZED"
    PENDING_ENTRY = "PENDING_ENTRY"
    OPEN = "OPEN"
    CLOSED = "CLOSED"

class StructuralObjectiveType(Enum):
    PREVIOUS_POC = "PREVIOUS_POC"
    OPPOSING_DISTRIBUTION_POC = "OPPOSING_DISTRIBUTION_POC"
    VALUE_AREA_HIGH = "VALUE_AREA_HIGH"
    VALUE_AREA_LOW = "VALUE_AREA_LOW"
    SESSION_POC = "SESSION_POC"


# ==============================================================================
# 2. STRUCURAL SCHEMAS & CONFIG PANELS
# ==============================================================================
@dataclass(frozen=True)
class AuctionObjective:
    objective_type: StructuralObjectiveType
    target_price: float
    invalidation_price: float

@dataclass(frozen=True)
class StructuralConfig:
    opening_proximity_pct: float = 0.0025
    value_area_pct: float = 0.70
    hvn_pct: float = 0.50
    distribution_merge_ticks: int = 15
    balanced_range_max_pct: float = 0.008
    atr_period: int = 14

@dataclass(frozen=True)
class ExecutionConfig:
    min_risk_pct: float = 0.0025       
    max_risk_pct: float = 0.0060       
    min_reward_pct: float = 0.0033     # Fix 4: Bounding rewards explicitly
    max_reward_pct: float = 0.0060

@dataclass(frozen=True)
class Candle:
    timestamp: str
    session_id: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    sub_footprint_deltas: List[Tuple[float, float]] = field(default_factory=list)

@dataclass(frozen=True)
class VolumeNode:
    price: float
    volume: float

@dataclass(frozen=True)
class DistributionCluster:
    cluster_id: str
    dist_type: DistributionType
    price_low: float
    price_high: float
    peak_price: float 
    total_volume: float

@dataclass(frozen=True)
class FairValueGap:
    upper_dist_id: str
    lower_dist_id: str
    price_low: float
    price_high: float
    lvn_center: float
    lvn_width: float
    behavioral_state: AcceptanceBehaviorState
    intent: RotationalIntent

@dataclass(frozen=True)
class SessionAuctionObjects:
    vah: float
    val: float
    poc: float
    high: float
    low: float
    distributions: Dict[str, DistributionCluster]
    fair_value_gap: Optional[FairValueGap]

@dataclass
class ObserverAssessment:
    classification: AuctionClassification
    state: InternalAuctionState
    objective: Optional[AuctionObjective]
    is_eligible_for_trading: bool
    reasoning: str

@dataclass
class ExchangeOrder:
    order_id: str
    symbol: str
    order_type: str        
    direction: str         
    price: float
    quantity: float
    status: OrderStatus = OrderStatus.UNSENT
    exchange_ref_id: Optional[str] = None

@dataclass
class LivePositionRecord:
    position_id: str
    playbook_id: str
    symbol: str
    direction: str
    state: LivePositionState
    target_entry: float
    structural_stop: float
    structural_target: float
    allocated_quantity: float
    entry_order: ExchangeOrder
    exit_bracket_order: Optional[ExchangeOrder] = None
    close_reason: Optional[str] = None
    updated_at: float = field(default_factory=time.time)


# ==============================================================================
# 3. AUCTION ACCEPTANCE ENGINE
# ==============================================================================
class AuctionAcceptanceEngine:
    def __init__(self):
        self.state = AcceptanceBehaviorState.OUTSIDE
        self.ticks_spent_in_state = 0
        self.volume_accumulated_in_zone = 0.0
        self.last_zone_bounds: Optional[Tuple[float, float]] = None

    def process_auction_step(self, bar: Candle, lvn_low: float, lvn_high: float, baseline_vol: float) -> AcceptanceBehaviorState:
        # Dynamic Reset Fix: Reset calculations if the LVN zone bounds drift bar-to-bar
        current_bounds = (lvn_low, lvn_high)
        if self.last_zone_bounds and self.last_zone_bounds != current_bounds:
            self.reset()
        self.last_zone_bounds = current_bounds

        is_inside = (lvn_low <= bar.close <= lvn_high) or (lvn_low <= bar.open <= lvn_high)
        
        zone_volume = 0.0
        if bar.sub_footprint_deltas:
            for prc, vol in bar.sub_footprint_deltas:
                if lvn_low <= prc <= lvn_high: zone_volume += vol
        else:
            if is_inside: zone_volume = bar.volume

        if self.state == AcceptanceBehaviorState.OUTSIDE:
            if is_inside:
                self.state = AcceptanceBehaviorState.ENTERED
                self.ticks_spent_in_state = 1
                self.volume_accumulated_in_zone = zone_volume
            else:
                self.ticks_spent_in_state = 0

        elif self.state == AcceptanceBehaviorState.ENTERED:
            self.ticks_spent_in_state += 1
            self.volume_accumulated_in_zone += zone_volume
            self.state = AcceptanceBehaviorState.TESTING if is_inside else AcceptanceBehaviorState.FAILED

        elif self.state == AcceptanceBehaviorState.TESTING:
            self.ticks_spent_in_state += 1
            self.volume_accumulated_in_zone += zone_volume
            if not is_inside:
                self.state = AcceptanceBehaviorState.FAILED
            elif self.volume_accumulated_in_zone > (baseline_vol * 1.1) or self.ticks_spent_in_state >= 3:
                self.state = AcceptanceBehaviorState.BUSINESS_DEVELOPING

        elif self.state == AcceptanceBehaviorState.BUSINESS_DEVELOPING:
            self.ticks_spent_in_state += 1
            self.volume_accumulated_in_zone += zone_volume
            if not is_inside:
                if bar.close > lvn_high or bar.close < lvn_low:
                    self.state = AcceptanceBehaviorState.ACCEPTED 
                else:
                    self.state = AcceptanceBehaviorState.FAILED
            elif self.volume_accumulated_in_zone >= (baseline_vol * 2.0):
                self.state = AcceptanceBehaviorState.ACCEPTED

        elif self.state in [AcceptanceBehaviorState.ACCEPTED, AcceptanceBehaviorState.REJECTED]:
            if not is_inside:
                self.state = AcceptanceBehaviorState.OUTSIDE
                self.ticks_spent_in_state = 0
                self.volume_accumulated_in_zone = 0.0

        elif self.state == AcceptanceBehaviorState.FAILED:
            self.state = AcceptanceBehaviorState.REJECTED if not is_inside else AcceptanceBehaviorState.TESTING

        return self.state

    def reset(self):
        self.state = AcceptanceBehaviorState.OUTSIDE
        self.ticks_spent_in_state = 0
        self.volume_accumulated_in_zone = 0.0
        self.last_zone_bounds = None


# ==============================================================================
# 4. FIXED AUCTION CLASSIFICATION ENGINE (BUG 1 FIXED)
# ==============================================================================
class AuctionClassificationEngine:
    def __init__(self):
        self.current_classification = AuctionClassification.UNCLASSIFIED

    def classify_session_topology(self, is_first_bar: bool, bar: Candle, current_obj: SessionAuctionObjects, prior_obj: Optional[SessionAuctionObjects], config: StructuralConfig) -> AuctionClassification:
        # Fix 1: Explicitly clear state or return to UNCLASSIFIED when the fair value gap collapses
        if current_obj.fair_value_gap is None and self.current_classification == AuctionClassification.DOUBLE_DISTRIBUTION:
            self.current_classification = AuctionClassification.UNCLASSIFIED
            return self.current_classification

        if self.current_classification == AuctionClassification.OPENING_ROTATION and prior_obj:
            if current_obj.poc > prior_obj.vah or current_obj.poc < prior_obj.val:
                self.current_classification = AuctionClassification.UNCLASSIFIED
                return self.current_classification

        if self.current_classification == AuctionClassification.DOUBLE_DISTRIBUTION and current_obj.fair_value_gap:
            if current_obj.fair_value_gap.behavioral_state == AcceptanceBehaviorState.ACCEPTED:
                self.current_classification = AuctionClassification.UNCLASSIFIED
                return self.current_classification

        # Context-matching logic rules
        if is_first_bar and prior_obj:
            if prior_obj.vah > 0 and abs(bar.open - prior_obj.vah) / prior_obj.vah <= config.opening_proximity_pct:
                self.current_classification = AuctionClassification.OPENING_ROTATION
                return self.current_classification

        if current_obj.fair_value_gap:
            self.current_classification = AuctionClassification.DOUBLE_DISTRIBUTION
            return self.current_classification

        if prior_obj and self.current_classification == AuctionClassification.UNCLASSIFIED:
            mid = (current_obj.high + current_obj.low) / 2.0
            range_pct = (current_obj.high - current_obj.low) / mid if mid > 0 else 0.0
            if len(current_obj.distributions) <= 1 and range_pct <= config.balanced_range_max_pct:
                self.current_classification = AuctionClassification.BALANCED_AUCTION
                return self.current_classification

        return self.current_classification


# ==============================================================================
# 5. FIXED VOLUME PROFILE & TRANSFORMATION ASSEMBLY (BUGS 2 & 3 FIXED)
# ==============================================================================
class VolumeProfileEngine:
    def __init__(self, tick_size: float, config: StructuralConfig):
        self.tick_size = tick_size
        self.config = config
        self.volume_by_price: Dict[float, float] = {}
        self.total_volume = 0.0
        self.session_high = float("-inf")
        self.session_low = float("inf")

    def snap(self, price: float) -> float:
        return round(round(price / self.tick_size) * self.tick_size, 5)

    def reset(self):
        self.volume_by_price.clear()
        self.total_volume = 0.0
        self.session_high = float("-inf")
        self.session_low = float("inf")

    def integrate_bar(self, bar: Candle):
        self.session_high = max(self.session_high, bar.high)
        self.session_low = min(self.session_low, bar.low)
        
        if bar.sub_footprint_deltas:
            for exact_price, volume_weight in bar.sub_footprint_deltas:
                snapped_p = self.snap(exact_price)
                self.volume_by_price[snapped_p] = self.volume_by_price.get(snapped_p, 0.0) + volume_weight
                self.total_volume += volume_weight
        else:
            price_span = max(bar.high - bar.low, self.tick_size)
            ticks_count = max(int(price_span / self.tick_size), 1)
            vol_per_tick = bar.volume / ticks_count
            for i in range(ticks_count):
                snapped_p = self.snap(bar.low + (i * self.tick_size))
                self.volume_by_price[snapped_p] = self.volume_by_price.get(snapped_p, 0.0) + vol_per_tick
                self.total_volume += vol_per_tick

    def compute_value_structures(self) -> Tuple[float, float, float]:
        if not self.volume_by_price: return 0.0, 0.0, 0.0
        poc = max(self.volume_by_price, key=self.volume_by_price.get)
        sorted_prices = sorted(self.volume_by_price.keys())
        poc_idx = sorted_prices.index(poc)
        lo_idx, hi_idx = poc_idx, poc_idx
        accumulated_vol = self.volume_by_price[poc]
        target_vol = self.total_volume * self.config.value_area_pct

        while accumulated_vol < target_vol and (lo_idx > 0 or hi_idx < len(sorted_prices) - 1):
            up_vol = self.volume_by_price[sorted_prices[hi_idx + 1]] if hi_idx < len(sorted_prices) - 1 else -1.0
            dn_vol = self.volume_by_price[sorted_prices[lo_idx - 1]] if lo_idx > 0 else -1.0
            if up_vol >= dn_vol and up_vol >= 0:
                hi_idx += 1
                accumulated_vol += up_vol
            elif dn_vol >= 0:
                lo_idx -= 1
                accumulated_vol += dn_vol
            else:
                break
        return poc, sorted_prices[hi_idx], sorted_prices[lo_idx]


class AuctionObjectEngine:
    def __init__(self, tick_size: float, config: StructuralConfig):
        self.tick_size = tick_size
        self.config = config

    def compile(self, profile: VolumeProfileEngine, behavior_state: AcceptanceBehaviorState, prior_obj: Optional[SessionAuctionObjects]) -> SessionAuctionObjects:
        poc, vah, val = profile.compute_value_structures()
        sorted_prices = sorted(profile.volume_by_price.keys())
        
        if len(sorted_prices) < 3:
            return SessionAuctionObjects(vah=vah, val=val, poc=poc, high=profile.session_high, low=profile.session_low, distributions={}, fair_value_gap=None)
            
        max_vol = max(profile.volume_by_price.values())
        hvns = []
        
        # Fix 3: Include the terminal max/min price boundary edge indexes during scanning safely
        for i in range(len(sorted_prices)):
            v = profile.volume_by_price[sorted_prices[i]]
            prev_v = profile.volume_by_price[sorted_prices[i-1]] if i > 0 else 0.0
            next_v = profile.volume_by_price[sorted_prices[i+1]] if i < len(sorted_prices) - 1 else 0.0
            
            if v >= prev_v and v >= next_v and v >= max_vol * self.config.hvn_pct:
                hvns.append(VolumeNode(sorted_prices[i], v))

        distribution_map: Dict[str, DistributionCluster] = {}
        fvg_obj = None

        if not hvns:
            dist_id = "DIST_SINGLE_CORE"
            distribution_map[dist_id] = DistributionCluster(dist_id, DistributionType.SINGLE, profile.session_low, profile.session_high, poc, profile.total_volume)
            return SessionAuctionObjects(vah=vah, val=val, poc=poc, high=profile.session_high, low=profile.session_low, distributions=distribution_map, fair_value_gap=None)

        clusters = [[hvns[0]]]
        for node in hvns[1:]:
            if node.price - clusters[-1][-1].price <= (self.tick_size * self.config.distribution_merge_ticks):
                clusters[-1].append(node)
            else:
                clusters.append([node])

        compiled_clusters = []
        for c in clusters:
            p_low, p_high = min(n.price for n in c), max(n.price for n in c)
            peak = max(c, key=lambda x: x.volume).price
            tot_v = sum(profile.volume_by_price[p] for p in profile.volume_by_price if p_low <= p <= p_high)
            compiled_clusters.append((p_low, p_high, peak, tot_v))

        # Fix 2: Sort based exclusively on structural total volume density to extract true distributions
        compiled_clusters.sort(key=lambda x: x[3], reverse=True)

        if len(compiled_clusters) == 1:
            dist_id = "DIST_SINGLE_CORE"
            distribution_map[dist_id] = DistributionCluster(dist_id, DistributionType.SINGLE, compiled_clusters[0][0], compiled_clusters[0][1], compiled_clusters[0][2], compiled_clusters[0][3])
        elif len(compiled_clusters) >= 2:
            # Safely designate positions sorted by price geometry after picking the top volume components
            picked_clusters = sorted(compiled_clusters[:2], key=lambda x: x[2])
            lower_data = picked_clusters[0]
            upper_data = picked_clusters[1]
            
            id_lower = "DIST_LOWER_VAL"
            id_upper = "DIST_UPPER_VAL"
            
            distribution_map[id_lower] = DistributionCluster(id_lower, DistributionType.LOWER, lower_data[0], lower_data[1], lower_data[2], lower_data[3])
            distribution_map[id_upper] = DistributionCluster(id_upper, DistributionType.UPPER, upper_data[0], upper_data[1], upper_data[2], upper_data[3])
            
            lvn_low = distribution_map[id_lower].price_high
            lvn_high = distribution_map[id_upper].price_low
            lvn_width = lvn_high - lvn_low
            lvn_center = lvn_low + (lvn_width / 2.0)
            
            intent = RotationalIntent.UNKNOWN
            if prior_obj:
                if profile.session_high > prior_obj.high and poc > prior_obj.poc: intent = RotationalIntent.INITIATIVE
                elif profile.session_low < prior_obj.low and poc < prior_obj.poc: intent = RotationalIntent.INITIATIVE
                else: intent = RotationalIntent.RESPONSIVE
            
            fvg_obj = FairValueGap(
                upper_dist_id=id_upper, lower_dist_id=id_lower,
                price_low=lvn_low, price_high=lvn_high,
                lvn_center=lvn_center, lvn_width=lvn_width,
                behavioral_state=behavior_state, intent=intent
            )

        return SessionAuctionObjects(vah=vah, val=val, poc=poc, high=profile.session_high, low=profile.session_low, distributions=distribution_map, fair_value_gap=fvg_obj)


class SessionManager:
    def __init__(self, tick_size: float, config: StructuralConfig):
        self.config = config
        self.current_profile = VolumeProfileEngine(tick_size, config)
        self.object_engine = AuctionObjectEngine(tick_size, config)
        self.acceptance_engine = AuctionAcceptanceEngine()
        
        self.previous_objects: Optional[SessionAuctionObjects] = None
        self.current_session_id: Optional[str] = None
        self.rolling_volume_history: List[float] = []

    def get_baseline_volume(self) -> float:
        return sum(self.rolling_volume_history) / len(self.rolling_volume_history) if self.rolling_volume_history else 1.0

    def process_candle(self, bar: Candle) -> Tuple[SessionAuctionObjects, bool, bool]:
        is_new_session = False
        is_first_bar = False
        
        self.rolling_volume_history.append(bar.volume)
        if len(self.rolling_volume_history) > 60: self.rolling_volume_history.pop(0)
        
        if self.current_session_id is None:
            self.current_session_id = bar.session_id
            is_new_session = True
            is_first_bar = True
        elif bar.session_id != self.current_session_id:
            self.previous_objects = self.object_engine.compile(self.current_profile, AcceptanceBehaviorState.OUTSIDE, None)
            self.current_profile.reset()
            self.acceptance_engine.reset()
            self.current_session_id = bar.session_id
            is_new_session = True
            is_first_bar = True

        self.current_profile.integrate_bar(bar)
        
        vol_baseline = self.get_baseline_volume()
        temp_obj = self.object_engine.compile(self.current_profile, AcceptanceBehaviorState.OUTSIDE, self.previous_objects)
        
        behavior_state = AcceptanceBehaviorState.OUTSIDE
        if temp_obj.fair_value_gap:
            behavior_state = self.acceptance_engine.process_auction_step(
                bar, temp_obj.fair_value_gap.price_low, temp_obj.fair_value_gap.price_high, vol_baseline
            )
            
        final_objects = self.object_engine.compile(self.current_profile, behavior_state, self.previous_objects)
        return final_objects, is_new_session, is_first_bar


class VolatilityEngine:
    def __init__(self, period: int = 14):
        self.period = period
        self.history: List[float] = []
        self.prev_close: Optional[float] = None

    def update(self, bar: Candle) -> float:
        if self.prev_close is None: tr = bar.high - bar.low
        else: tr = max(bar.high - bar.low, abs(bar.high - self.prev_close), abs(bar.low - self.prev_close))
        self.history.append(tr)
        if len(self.history) > self.period * 3: self.history.pop(0)
        self.prev_close = bar.close
        return sum(self.history[-self.period:]) / self.period if len(self.history) >= self.period else max(tr, 1.0)


# ==============================================================================
# 6. THE DECISIVE OBSERVER 
# ==============================================================================
class AuctionObserver:
    def __init__(self):
        self.current_state = InternalAuctionState.OBSERVING

    def observe(self, classification: AuctionClassification, current_obj: SessionAuctionObjects, prior_obj: Optional[SessionAuctionObjects], bar: Candle, atm_atr: float) -> ObserverAssessment:
        if classification == AuctionClassification.UNCLASSIFIED:
            self.current_state = InternalAuctionState.OBSERVING
            return ObserverAssessment(classification, self.current_state, None, False, "Context neutral. Accumulating distribution data.")

        # 1. Opening Auction Rotations
        if classification == AuctionClassification.OPENING_ROTATION and prior_obj:
            self.current_state = InternalAuctionState.ROTATION_UNDERWAY
            obj = AuctionObjective(
                objective_type=StructuralObjectiveType.PREVIOUS_POC,
                target_price=prior_obj.poc,
                invalidation_price=prior_obj.high + atm_atr if bar.close > prior_obj.poc else prior_obj.low - atm_atr
            )
            return ObserverAssessment(classification, self.current_state, obj, True, "Opening node rejection confirmed. Target matches historical mean POC.")

        # 2. Double Distributions
        elif classification == AuctionClassification.DOUBLE_DISTRIBUTION and current_obj.fair_value_gap:
            fvg = current_obj.fair_value_gap
            
            if fvg.behavioral_state in [AcceptanceBehaviorState.ENTERED, AcceptanceBehaviorState.TESTING, AcceptanceBehaviorState.BUSINESS_DEVELOPING]:
                self.current_state = InternalAuctionState.TESTING_ACCEPTANCE
                return ObserverAssessment(classification, self.current_state, None, False, "Price testing structural LVN liquidity gap. Neutral execution mode.")
                
            elif fvg.behavioral_state == AcceptanceBehaviorState.REJECTED:
                self.current_state = InternalAuctionState.ROTATION_UNDERWAY
                if "DIST_LOWER_VAL" in current_obj.distributions and "DIST_UPPER_VAL" in current_obj.distributions:
                    lower_poc = current_obj.distributions["DIST_LOWER_VAL"].peak_price
                    obj = AuctionObjective(
                        objective_type=StructuralObjectiveType.OPPOSING_DISTRIBUTION_POC,
                        target_price=lower_poc,
                        invalidation_price=fvg.price_high + (atm_atr * 0.5)
                    )
                    return ObserverAssessment(classification, self.current_state, obj, True, "LVN structural rejection verified. Rotational destination active.")

            elif fvg.behavioral_state == AcceptanceBehaviorState.ACCEPTED:
                self.current_state = InternalAuctionState.STRUCTURAL_INVALIDATION
                return ObserverAssessment(classification, self.current_state, None, False, "LVN gap filled with volume. Distribution parameters collapsed.")

        # 3. Balanced Range Brackets
        elif classification == AuctionClassification.BALANCED_AUCTION:
            if bar.close <= current_obj.vah and bar.high >= current_obj.vah:
                self.current_state = InternalAuctionState.ROTATION_UNDERWAY
                obj = AuctionObjective(
                    objective_type=StructuralObjectiveType.SESSION_POC,
                    target_price=current_obj.poc,
                    invalidation_price=current_obj.high + (atm_atr * 0.5)
                )
                return ObserverAssessment(classification, self.current_state, obj, True, "Responsive boundary defense confirmed at range ceiling.")

        return ObserverAssessment(classification, self.current_state, None, False, "Awaiting valid structural confirmation vectors.")


# ==============================================================================
# 7. PLAYBOOK LIBRARY
# ==============================================================================
class PlaybookLibrary:
    @staticmethod
    def extract_trade_plan(assessment: ObserverAssessment, current_bar: Candle) -> Optional[Tuple[float, float, float]]:
        if not assessment.is_eligible_for_trading or not assessment.objective:
            return None
            
        objective_price = assessment.objective.target_price
        invalidation_price = assessment.objective.invalidation_price
        entry_price = current_bar.close
        
        is_long = objective_price > entry_price
        if is_long and invalidation_price >= entry_price: return None
        if not is_long and invalidation_price <= entry_price: return None
        
        return entry_price, invalidation_price, objective_price


# ==============================================================================
# 8. THE NARRATOR
# ==============================================================================
class AuctionNarrator:
    @staticmethod
    def generate_narrative_log(assessment: ObserverAssessment, current_bar: Candle) -> str:
        lines = [f"\n[AUCTIONOS TIMELINE LOG @ {current_bar.timestamp}]"]
        lines.append(f" -> Classification Target: {assessment.classification.value}")
        lines.append(f" -> Operational State: {assessment.state.value}")
        lines.append(f" -> Brain Reasoning: {assessment.reasoning}")
        if assessment.objective:
            lines.append(f" -> Mapped Objective Node: {assessment.objective.objective_type.value} [Target: ${assessment.objective.target_price:.2f}]")
        return "\n".join(lines)


# ==============================================================================
# 9. EXECUTION LAYER & SYMMETRIC RISK TRAILING (BUGS 4 & 5 FIXED)
# ==============================================================================
class StateDatabaseLedger:
    def __init__(self): self._db_mock: Dict[str, str] = {}
    def commit_record(self, record: LivePositionRecord):
        record.updated_at = time.time()
        self._db_mock[record.position_id] = json.dumps(asdict(record), cls=CustomAuctionEncoder)

class AbstractBrokerGateway(ABC):
    @abstractmethod
    def get_live_equity(self) -> float: pass
    @abstractmethod
    def route_exchange_order(self, order: ExchangeOrder) -> Tuple[OrderStatus, Optional[str]]: pass
    @abstractmethod
    def route_native_oco_bracket(self, pos_id: str, qty: float, stop: float, target: float, side: str) -> Tuple[OrderStatus, Optional[str]]: pass
    @abstractmethod
    def cancel_order_on_book(self, ref_id: str) -> bool: pass
    @abstractmethod
    def modify_active_bracket_risk(self, ref_id: str, new_stop: float) -> bool: pass

class MockPaperExchangeAdapter(AbstractBrokerGateway):
    def __init__(self, cash: float = 100000.0): self.cash = cash
    def get_live_equity(self) -> float: return self.cash
    def route_exchange_order(self, order: ExchangeOrder) -> Tuple[OrderStatus, Optional[str]]: return OrderStatus.SUBMITTED, f"ex_ent_{uuid.uuid4().hex[:4]}"
    def route_native_oco_bracket(self, pos_id: str, qty: float, stop: float, target: float, side: str) -> Tuple[OrderStatus, Optional[str]]: return OrderStatus.SUBMITTED, f"ex_oco_{uuid.uuid4().hex[:4]}"
    def cancel_order_on_book(self, ref_id: str) -> bool: return True
    def modify_active_bracket_risk(self, ref_id: str, new_stop: float) -> bool: return True

class CustomAuctionEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, Enum): return obj.value
        return super().default(obj)

class ProductionRiskManager:
    def __init__(self, broker: AbstractBrokerGateway, db: StateDatabaseLedger, tick_size: float):
        self.broker = broker
        self.db = db
        self.tick_size = tick_size
        self.cache: Dict[str, LivePositionRecord] = {}

    def enforce_unconditional_risk_pulse(self, bar: Candle, assessment: ObserverAssessment, current_obj: SessionAuctionObjects):
        for pos in list(self.cache.values()):
            if pos.state != LivePositionState.OPEN: continue
            
            # Fix 5: Symmetric trailing stop implementation for LONG positions matching the SHORT logic
            if pos.direction == "LONG" and current_obj.poc > pos.target_entry:
                buffered_poc_floor = current_obj.poc - (self.tick_size * 6)
                if buffered_poc_floor > pos.structural_stop:
                    pos.structural_stop = buffered_poc_floor
                    if pos.exit_bracket_order and pos.exit_bracket_order.exchange_ref_id:
                        self.broker.modify_active_bracket_risk(pos.exit_bracket_order.exchange_ref_id, pos.structural_stop)
                    self.db.commit_record(pos)

            elif pos.direction == "SHORT" and current_obj.poc < pos.target_entry:
                buffered_poc_ceiling = current_obj.poc + (self.tick_size * 6)
                if buffered_poc_ceiling < pos.structural_stop:
                    pos.structural_stop = buffered_poc_ceiling
                    if pos.exit_bracket_order and pos.exit_bracket_order.exchange_ref_id:
                        self.broker.modify_active_bracket_risk(pos.exit_bracket_order.exchange_ref_id, pos.structural_stop)
                    self.db.commit_record(pos)

            if assessment.state == InternalAuctionState.STRUCTURAL_INVALIDATION:
                logger.critical(f"[CIRCUIT BREAKER ACCELERATION] Context collapsed. Terminating {pos.position_id}.")
                if pos.exit_bracket_order and pos.exit_bracket_order.exchange_ref_id:
                    self.broker.cancel_order_on_book(pos.exit_bracket_order.exchange_ref_id)
                pos.state = LivePositionState.CLOSED
                pos.close_reason = "OBSERVER SIGNALED CONTEXT INVALIDATION"
                self.db.commit_record(pos)

    def allocate_and_route(self, entry: float, stop: float, target: float, config: ExecutionConfig, symbol: str) -> Optional[LivePositionRecord]:
        r_dist = abs(entry - stop)
        if r_dist <= 0 or entry <= 0: return None
        
        # Risk bounding
        fraction = max(config.min_risk_pct, min((r_dist / entry), config.max_risk_pct))
        
        # Fix 4: Bound reward targets based on execution parameters
        reward_dist = abs(target - entry)
        clamped_reward_dist = max(entry * config.min_reward_pct, min(reward_dist, entry * config.max_reward_pct))
        target = (entry + clamped_reward_dist) if target > entry else (entry - clamped_reward_dist)
        
        qty = (self.broker.get_live_equity() * fraction) / r_dist
        direction = "LONG" if target > entry else "SHORT"
        
        eo = ExchangeOrder(f"ord_{uuid.uuid4().hex[:6]}", symbol, "LIMIT", "BUY" if direction == "LONG" else "SELL", entry, qty)
        pos = LivePositionRecord(
            position_id=f"pos_{uuid.uuid4().hex[:6]}", playbook_id="STATE_DRIVEN_REVERSION",
            symbol=symbol, direction=direction, state=LivePositionState.PENDING_ENTRY,
            target_entry=entry, structural_stop=stop, structural_target=target,
            allocated_quantity=qty, entry_order=eo
        )
        
        status, ex_id = self.broker.route_exchange_order(eo)
        pos.entry_order.status = status
        pos.entry_order.exchange_ref_id = ex_id
        
        self.db.commit_record(pos)
        self.cache[pos.position_id] = pos
        return pos


# ==============================================================================
# 10. RUNTIME SYSTEM INTEGRATION CONTROLLER
# ==============================================================================
class AuctionOS_Runtime_Engine:
    def __init__(self, tick_size: float, s_config: StructuralConfig, e_config: ExecutionConfig):
        self.s_config = s_config
        self.e_config = e_config
        self.db = StateDatabaseLedger()
        self.broker = MockPaperExchangeAdapter()
        
        self.session_manager = SessionManager(tick_size, s_config)
        self.volatility_engine = VolatilityEngine(period=s_config.atr_period)
        
        self.classification_engine = AuctionClassificationEngine()
        self.observer = AuctionObserver()
        self.prm = ProductionRiskManager(self.broker, self.db, tick_size)

    def register_realtime_candle_event(self, bar: Candle, symbol: str):
        atr_value = self.volatility_engine.update(bar)
        current_objects, is_new_session, is_first_bar = self.session_manager.process_candle(bar)
        
        active_classification = self.classification_engine.classify_session_topology(
            is_first_bar, bar, current_objects, self.session_manager.previous_objects, self.s_config
        )
        
        assessment = self.observer.observe(active_classification, current_objects, self.session_manager.previous_objects, bar, atr_value)
        
        print(AuctionNarrator.generate_narrative_log(assessment, bar))
        
        self.prm.enforce_unconditional_risk_pulse(bar, assessment, current_objects)
        
        has_active_allocations = any(p.state != LivePositionState.CLOSED for p in self.prm.cache.values())
        if not has_active_allocations and assessment.is_eligible_for_trading:
            trade_params = PlaybookLibrary.extract_trade_plan(assessment, bar)
            if trade_params:
                entry, stop, target = trade_params
                self.prm.allocate_and_route(entry, stop, target, self.e_config, symbol)


# ==============================================================================
# 11. TESTING & VALIDATION HARNESS
# ==============================================================================
if __name__ == "__main__":
    print("=== INITIALIZING AUCTIONOS V4.2 CORE SYSTEM ENVIRONMENT ===")
    engine = AuctionOS_Runtime_Engine(tick_size=0.50, s_config=StructuralConfig(), e_config=ExecutionConfig())
    
    for t in range(5): engine.session_manager.rolling_volume_history.append(20000.0)
        
    footprint_open = [(60000.0 + (i * 10), 1500.0) for i in range(20)]
    footprint_test = [(60180.0 + (i * 5), 4500.0) for i in range(5)] 
    
    feed = [
        Candle("09:30", "SESS_01", 60000.0, 60200.0, 59900.0, 60150.0, 50000, sub_footprint_deltas=footprint_open),
        Candle("09:45", "SESS_01", 60150.0, 60250.0, 60100.0, 60220.0, 65000, sub_footprint_deltas=footprint_test),
        Candle("10:00", "SESS_01", 60220.0, 60300.0, 59800.0, 59850.0, 95000) 
    ]

    print("\n--- PROCESSING REAL-TIME DATA STREAM THROUGH CLEAN ARCHITECTURE ---")
    for candle in feed:
        engine.register_realtime_candle_event(candle, "BTC_USDT")