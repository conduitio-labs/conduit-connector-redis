// Copyright © 2026 Meroxa, Inc. & Gophers Lab Technologies Pvt. Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package codes

// EntryUnrepresentable: a stream entry cannot be turned into a record
// without changing it: a field name appears twice in the entry (XADD keeps
// both), or a field name or value is not valid UTF-8 (binary data), which
// the record's JSON payload cannot hold.
const EntryUnrepresentable = "REDIS_ENTRY_UNREPRESENTABLE"
