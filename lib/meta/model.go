/*
 * Copyright 2021 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package meta

const TimeAttributeKey = "senergy/time_path"

type DeviceTypeCommand struct {
	Command    Command    `json:"command"`
	Id         string     `json:"id"`
	Owner      string     `json:"owner"`
	DeviceType DeviceType `json:"device_type"`
}

type Command string

type DeviceType struct {
	Id            string    `json:"id"`
	Name          string    `json:"name"`
	Description   string    `json:"description"`
	Services      []Service `json:"services"`
	DeviceClassId string    `json:"device_class_id"`
	RdfType       string    `json:"rdf_type"`
}

type Attribute struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type Service struct {
	Id          string      `json:"id"`
	LocalId     string      `json:"local_id"`
	Name        string      `json:"name"`
	Description string      `json:"description"`
	Interaction Interaction `json:"interaction"`
	AspectIds   []string    `json:"aspect_ids"`
	ProtocolId  string      `json:"protocol_id"`
	Inputs      []Content   `json:"inputs"`
	Outputs     []Content   `json:"outputs"`
	FunctionIds []string    `json:"function_ids"`
	RdfType     string      `json:"rdf_type"`
	Attributes  []Attribute `json:"attributes"`
}

type Interaction string

type Content struct {
	Id                string          `json:"id"`
	ContentVariable   ContentVariable `json:"content_variable"`
	Serialization     string          `json:"serialization"`
	ProtocolSegmentId string          `json:"protocol_segment_id"`
}

type Type string

type ContentVariable struct {
	Id                   string            `json:"id"`
	Name                 string            `json:"name"`
	Type                 Type              `json:"type"`
	SubContentVariables  []ContentVariable `json:"sub_content_variables"`
	CharacteristicId     string            `json:"characteristic_id"`
	Value                interface{}       `json:"value"`
	SerializationOptions []string          `json:"serialization_options"`
	UnitReference        string            `json:"unit_reference,omitempty"`
}

type Envelope struct {
	DeviceId  string                 `json:"device_id,omitempty"`
	ServiceId string                 `json:"service_id,omitempty"`
	Value     map[string]interface{} `json:"value"`
	// Correction is set if the message corrects the point at its record time (or senergy/time_path) instead of
	// adding a new one. A correction with a nil Value deletes that point.
	Correction *Correction `json:"correction,omitempty"`
}

type Correction struct {
	// Previous is the value the correction replaces, same form as Value; optional. If set, the correction applies only
	// to the rows at its time that hold previous in each field previous carries (see PreviousFields).
	Previous map[string]interface{} `json:"previous,omitempty"`
	// Source names the originator of the correction, optional
	Source string `json:"source,omitempty"`
}

// PreviousFields returns the fields a point must hold to be the one the correction replaces or deletes, keyed by
// their dot-separated path in the value. Fields previous leaves out or sets to null are not compared, and neither is
// the field of senergy/time_path: the time of the point is compared already. An empty result, as for a correction
// without previous, matches every point at the time.
func (c *Correction) PreviousFields(service Service) map[string]interface{} {
	result := map[string]interface{}{}
	if c == nil || c.Previous == nil {
		return result
	}
	collectFields(c.Previous, "", result)
	if timePath := TimePath(service); timePath != "" {
		delete(result, timePath)
	}
	return result
}

// collectFields adds the non-null leaves of m to result; lists are leaves.
func collectFields(m map[string]interface{}, prefix string, result map[string]interface{}) {
	for k, v := range m {
		switch child := v.(type) {
		case nil:
		case map[string]interface{}:
			collectFields(child, prefix+k+".", result)
		default:
			result[prefix+k] = v
		}
	}
}

// TimePath returns the senergy/time_path of a service, or "" if it has none.
func TimePath(service Service) string {
	for _, attr := range service.Attributes {
		if attr.Key == TimeAttributeKey && len(attr.Value) > 0 {
			return attr.Value
		}
	}
	return ""
}

// IsDeletion reports whether the message removes the point at its time without writing a new one.
func (e Envelope) IsDeletion() bool {
	return e.Correction != nil && e.Value == nil
}

const (
	String  Type = "https://schema.org/Text"
	Integer Type = "https://schema.org/Integer"
	Float   Type = "https://schema.org/Float"
	Boolean Type = "https://schema.org/Boolean"

	List      Type = "https://schema.org/ItemList"
	Structure Type = "https://schema.org/StructuredValue"
)
