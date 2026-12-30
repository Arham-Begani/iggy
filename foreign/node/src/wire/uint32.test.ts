// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { MAX_U32 } from '../constant.js';
import { GET_CLIENT } from './client/get-client.command.js';
import { serializeIdentifier } from './identifier.utils.js';
import { FETCH_MESSAGES } from './message/fetch-messages.command.js';
import { Partitioning, serializePartitioning } from './message/partitioning.utils.js';
import { PollingStrategy, serializePollMessages } from './message/poll.utils.js';
import { uint32ToBuf } from './number.utils.js';
import { Consumer, serializeGetOffset } from './offset/offset.utils.js';
import { serializePartitionRoute } from './partition/partition-route.js';
import { serializePartitionParams } from './partition/partition.utils.js';
import { CREATE_TOPIC } from './topic/create-topic.command.js';

const fetch = (partitionId: number, count: number) => FETCH_MESSAGES.serialize({
  streamId: 1, topicId: 1, consumer: Consumer.Single, count, autocommit: false,
  targets: [{ partitionId, pollingStrategy: PollingStrategy.Next }]
});

describe('unsigned 32-bit wire values', () => {
  const encoders: Record<string, (value: number) => Buffer> = {
    'numeric identifier': serializeIdentifier,
    'client ID': clientId => GET_CLIENT.serialize({ clientId }),
    'partition count': count => serializePartitionParams(1, 1, count),
    'topic partition count': partitionCount => CREATE_TOPIC.serialize({ streamId: 1, name: 't', partitionCount }),
    'offset partition': id => serializeGetOffset(1, 1, Consumer.Single, id),
    'route partition': id => serializePartitionRoute(1, 1, id),
    'partition ID': id => serializePartitioning(Partitioning.PartitionId(id)),
    'numeric message key': key => serializePartitioning(Partitioning.MessageKey(key)),
    'poll count': count => serializePollMessages(1, 1, Consumer.Single, 1, PollingStrategy.Next, count),
    'fetch count': count => fetch(1, count),
    'fetch partition': id => fetch(id, 1)
  };

  for (const [field, encode] of Object.entries(encoders)) {
    it(`rejects NaN and fractions for ${field}`, () => {
      for (const value of [NaN, 1.9])
        assert.throws(() => encode(value), RangeError);
    });
  }

  it('preserves the full u32 range and little-endian byte order', () => {
    assert.equal(uint32ToBuf(0).toString('hex'), '00000000');
    assert.equal(uint32ToBuf(0x12345678).toString('hex'), '78563412');
    assert.equal(uint32ToBuf(MAX_U32).toString('hex'), 'ffffffff');
    for (const value of [-1, MAX_U32 + 1, Infinity, -Infinity, NaN, 1.9])
      assert.throws(() => uint32ToBuf(value), RangeError);
  });

  it('keeps the narrower partition count limits', () => {
    for (const count of [0, 1001])
      assert.throws(() => serializePartitionParams(1, 1, count), /between 1 and 1000/);
    for (const count of [1, 1000])
      assert.equal(serializePartitionParams(1, 1, count).subarray(-4).readUInt32LE(), count);
  });
});
