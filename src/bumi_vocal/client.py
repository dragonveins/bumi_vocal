import enum
import time
from typing import Optional
import cyclonedds
from cyclonedds.domain import DomainParticipant
from cyclonedds.pub import DataWriter, Publisher
from cyclonedds.qos import Policy, Qos
from cyclonedds.sub import DataReader, Subscriber
from cyclonedds.topic import Topic
from cyclonedds.util import duration

from noetix.bumi.agent import asr, llm, tts
from noetix.bumi.agent._bumi import OpType
from noetix.bumi.agent.common.config._bumi import WakeupWords
from noetix.bumi.agent.system import Sleep, Wakeup, Reset

class BumiVocalClient:

    class InterruptMode(enum.IntEnum):
        Interrupt = 0
        HighPrio = 1
        Normal = 2

    def __init__(self):
        self._participant = DomainParticipant()
        self._pub = Publisher(self._participant)
        self._sub = Subscriber(self._participant)

        self._msg_id = 0

        self._init_dds()

    def _init_dds(self):
        self._call_qos = Qos(Policy.Reliability.Reliable(duration(seconds=0.5)))
        self._res_qos = Qos(Policy.Reliability.Reliable(duration(seconds=0.5)), Policy.Durability.TransientLocal, Policy.History.KeepLast(1))

        self._wakeup_topic = Topic(self._participant, "/noetix/bumi/agent/system/wakeup", Wakeup)
        self._wake_writer = DataWriter(self._pub, self._wakeup_topic, self._call_qos)

        self._sleep_topic = Topic(self._participant, "/noetix/bumi/agent/system/sleep", Sleep)
        self._sleep_writer = DataWriter(self._pub, self._sleep_topic, self._call_qos)

        self._reset_topic = Topic(self._participant, "/noetix/bumi/agent/system/reset", Reset)
        self._reset_writer = DataWriter(self._pub, self._reset_topic, self._call_qos)

        self._wakeup_words_opt_topic = Topic(self._participant, "/noetix/bumi/agent/common/config/wakeup_words/opt", WakeupWords)
        self._wakeup_words_topic = Topic(self._participant, "/noetix/bumi/agent/common/config/wakeup_words", WakeupWords)
        self._wakeup_words_opt_writer = DataWriter(self._pub, self._wakeup_words_opt_topic, self._call_qos)
        self._wakeup_words_reader = DataReader(self._sub, self._wakeup_words_topic, self._res_qos)

        self._tts_config_opt_topic = Topic(self._participant, "/noetix/bumi/agent/tts/config/opt", tts.Config)
        self._tts_config_topic = Topic(self._participant, "/noetix/bumi/agent/tts/config", tts.Config)
        self._tts_config_opt_writer = DataWriter(self._pub, self._tts_config_opt_topic, self._call_qos)
        self._tts_config_reader = DataReader(self._sub, self._tts_config_topic, self._res_qos)


        self._asr_config_opt_topic = Topic(self._participant, "/noetix/bumi/agent/asr/config/opt", asr.Config)
        self._asr_config_topic = Topic(self._participant, "/noetix/bumi/agent/asr/config", asr.Config)
        self._asr_config_opt_writer = DataWriter(self._pub, self._asr_config_opt_topic, self._call_qos)
        self._asr_config_reader = DataReader(self._sub, self._asr_config_topic, self._res_qos)

        self._llm_config_opt_topic = Topic(self._participant, "/noetix/bumi/agent/llm/config/opt", llm.Config)
        self._llm_config_topic = Topic(self._participant, "/noetix/bumi/agent/llm/config", llm.Config)
        self._llm_config_opt_writer = DataWriter(self._pub, self._llm_config_opt_topic, self._call_qos)
        self._llm_config_reader = DataReader(self._sub, self._llm_config_topic, self._res_qos)

        self._llm_text_input_topic = Topic(self._participant, "/noetix/bumi/agent/llm/text_input", llm.TextInput)
        self._llm_text_input_writer = DataWriter(self._pub, self._llm_text_input_topic, self._call_qos)

    def _inc_msg(self):
        self._msg_id += 1
        return self._msg_id

    def _sec_to_nsec(self, time: float) -> int:
        return int(time * 1000_000_000)

    def wait_for_server(self, timeout = 1):
        t = 0
        while t < timeout:
            ret = self._wake_writer.get_matched_subscriptions()
            if len(ret) > 0:
                return True
            time.sleep(0.1)
            t += 0.1
        else:
            return False

    def send_wakeup(self, say_response = False, timeout = 0.5):
        '''
        sending wake message, may block
        '''
        msg = Wakeup(self._inc_msg(), False)
        self._wake_writer.write(msg)
        return self._wake_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout))

    def send_sleep(self, say_response = False, timeout = 0.5):
        '''
        sending sleep message, may block
        '''
        msg = Sleep(self._inc_msg(), False)
        self._sleep_writer.write(msg)
        return self._wake_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout))

    def send_reset(self, timeout = 0.5):
        '''
        sending reset message, may block
        ret: True when success, False when failed
        '''
        id = self._inc_msg()
        msg = Reset(id)
        self._reset_writer.write(msg)
        return self._reset_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout))

    def get_tts_config(self, timeout = 0.5) -> Optional[str]:
        id = self._inc_msg()
        msg = tts.Config(id, OpType.OP_GET, "")
        self._tts_config_reader.take()
        self._tts_config_opt_writer.write(msg)
        if not self._tts_config_opt_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout)):
            return None
        try:
            res = self._tts_config_reader.take_one(timeout=self._sec_to_nsec(timeout))
            if res.message_id != id:
                return None
            return res.tts_config
        except TimeoutError as e:
            return None
        except StopIteration:
            return None


    def update_tts_config(self, config: str, timeout = 0.5):
        msg = tts.Config(self._inc_msg(), OpType.OP_SET, config)
        self._tts_config_opt_writer.write(msg)
        return self._tts_config_opt_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout))


    def get_asr_config(self, timeout = 0.5) -> Optional[str]:
        id = self._inc_msg()
        msg = asr.Config(id, OpType.OP_GET, "")
        self._asr_config_reader.take()
        self._asr_config_opt_writer.write(msg)
        if not self._asr_config_opt_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout)):
            return None
        try:
            res = self._asr_config_reader.take_one(timeout=self._sec_to_nsec(timeout))
            if res.message_id != id:
                return None
            return res.asr_config
        except TimeoutError as e:
            return None
        except StopIteration:
            return None


    def update_asr_config(self, config: str, timeout = 0.5):
        msg = asr.Config(self._inc_msg(), OpType.OP_SET, config)
        self._asr_config_opt_writer.write(msg)
        return self._asr_config_opt_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout))


    def get_llm_config(self, timeout = 0.5) -> Optional[str]:
        id = self._inc_msg()
        msg = llm.Config(id, OpType.OP_GET, "")
        self._llm_config_reader.take()
        self._llm_config_opt_writer.write(msg)
        if not self._llm_config_opt_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout)):
            return None
        try:
            res = self._llm_config_reader.take_one(timeout=self._sec_to_nsec(timeout))
            if res.message_id != id:
                return None
            return res.llm_config
        except TimeoutError as e:
            return None
        except StopIteration:
            return None

    def update_llm_config(self, config: str, timeout = 0.5):
        msg = llm.Config(self._inc_msg(), OpType.OP_SET, config)
        self._llm_config_opt_writer.write(msg)
        return self._llm_config_opt_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout))

    def get_wakeup_words(self, timeout = 0.5) -> Optional[str]:
        id = self._inc_msg()
        msg = WakeupWords(id, OpType.OP_GET, "")
        self._wakeup_words_reader.take()
        self._wakeup_words_opt_writer.write(msg)
        if not self._wakeup_words_opt_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout)):
            return None
        try:
            res = self._wakeup_words_reader.take_one(timeout=self._sec_to_nsec(timeout))
            if res.message_id != id:
                return None
            return res.wakeup_words
        except TimeoutError as e:
            return None
        except StopIteration:
            return None


    def update_wakeup_words(self, words: str, timeout = 0.5):
        msg = WakeupWords(self._inc_msg(), OpType.OP_SET, words)
        self._wakeup_words_opt_writer.write(msg)
        return self._wakeup_words_opt_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout))

    def input_text(self, text: str, mode : InterruptMode = InterruptMode.Normal, timeout = 0.5):
        msg = llm.TextInput(self._inc_msg(), text, mode)
        self._llm_text_input_writer.write(msg)
        return self._llm_config_opt_writer.wait_for_acks(timeout=self._sec_to_nsec(timeout))
