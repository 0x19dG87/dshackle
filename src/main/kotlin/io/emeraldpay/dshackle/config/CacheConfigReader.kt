/**
 * Copyright (c) 2020 EmeraldPay, Inc
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.emeraldpay.dshackle.config

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.Global
import io.emeraldpay.dshackle.foundation.YamlConfigReader
import org.yaml.snakeyaml.nodes.MappingNode
import org.yaml.snakeyaml.nodes.ScalarNode

class CacheConfigReader : YamlConfigReader<CacheConfig>() {

    override fun read(input: MappingNode?): CacheConfig? {
        return getMapping(input, "cache")?.let { node ->
            val config = CacheConfig()
            getMapping(node, "redis")?.let { redisNode ->
                val redis = CacheConfig.Redis()
                val enabled = getValueAsBool(redisNode, "enabled") ?: true
                if (enabled) {
                    getValueAsString(redisNode, "host")?.let {
                        redis.host = it
                    }
                    getValueAsInt(redisNode, "port")?.let {
                        redis.port = it
                    }
                    getValueAsInt(redisNode, "db")?.let {
                        redis.db = it
                    }
                    getValueAsString(redisNode, "password")?.let {
                        redis.password = it
                    }
                    config.redis = redis
                }
            }
            val pinnedEnabled = getValueAsBool(node, "pinned-requests")?.also { config.pinnedRequests = it }
            val pinnedTtl = getValueAsDuration(node, "pinned-ttl")?.takeIf { !it.isNegative && !it.isZero }?.also { config.pinnedTtl = it }
            val memory = getMapping(node, "memory")
            memory?.let { memNode ->
                getValueAsInt(memNode, "blocks")?.let { config.memory.blocks = it }
                getValueAsInt(memNode, "heights")?.let { config.memory.heights = it }
                getValueAsInt(memNode, "txs")?.let { config.memory.txs = it }
                getValueAsInt(memNode, "receipt-blocks")?.let { config.memory.receiptBlocks = it }
            }
            val reorg = getMapping(node, "reorg-depth")
            reorg?.value?.forEach { tuple ->
                val name = (tuple.keyNode as ScalarNode).value
                val depth = getValueAsInt(reorg, name)?.takeIf { it >= 0 }
                    ?: throw IllegalArgumentException("cache.reorg-depth.$name must be a number >= 0")
                if (name == "default") {
                    config.defaultReorgDepth = depth
                } else {
                    val chain = Global.chainById(name)
                    if (chain == Chain.UNSPECIFIED) {
                        throw IllegalArgumentException("Unknown chain in cache.reorg-depth: $name")
                    }
                    config.reorgDepth += chain to depth
                }
            }
            if (config.redis == null && memory == null && reorg == null && pinnedEnabled == null && pinnedTtl == null) {
                return null
            }
            config
        }
    }
}
