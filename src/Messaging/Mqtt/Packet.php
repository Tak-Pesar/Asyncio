<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging\Mqtt;

use Tak\Asyncio\Messaging\MessagingError;

final class Packet {
	public const int CONNECT = 1;
	public const int CONNACK = 2;
	public const int PUBLISH = 3;
	public const int PUBACK = 4;
	public const int PUBREC = 5;
	public const int PUBREL = 6;
	public const int PUBCOMP = 7;
	public const int SUBSCRIBE = 8;
	public const int SUBACK = 9;
	public const int UNSUBSCRIBE = 10;
	public const int UNSUBACK = 11;
	public const int PINGREQ = 12;
	public const int PINGRESP = 13;
	public const int DISCONNECT = 14;
	public const int AUTH = 15;

	public const array PROPERTIES = array(
		'payloadFormat'=>array(0x01,'byte'),
		'messageExpiry'=>array(0x02,'int'),
		'contentType'=>array(0x03,'string'),
		'responseTopic'=>array(0x08,'string'),
		'correlationData'=>array(0x09,'binary'),
		'subscriptionIdentifier'=>array(0x0b,'varint'),
		'sessionExpiry'=>array(0x11,'int'),
		'assignedClientId'=>array(0x12,'string'),
		'serverKeepAlive'=>array(0x13,'short'),
		'authenticationMethod'=>array(0x15,'string'),
		'authenticationData'=>array(0x16,'binary'),
		'requestProblemInformation'=>array(0x17,'byte'),
		'willDelay'=>array(0x18,'int'),
		'requestResponseInformation'=>array(0x19,'byte'),
		'responseInformation'=>array(0x1a,'string'),
		'serverReference'=>array(0x1c,'string'),
		'reasonString'=>array(0x1f,'string'),
		'receiveMaximum'=>array(0x21,'short'),
		'topicAliasMaximum'=>array(0x22,'short'),
		'topicAlias'=>array(0x23,'short'),
		'maximumQos'=>array(0x24,'byte'),
		'retainAvailable'=>array(0x25,'byte'),
		'userProperties'=>array(0x26,'pairs'),
		'maximumPacketSize'=>array(0x27,'int'),
		'wildcardSubscriptionAvailable'=>array(0x28,'byte'),
		'subscriptionIdentifierAvailable'=>array(0x29,'byte'),
		'sharedSubscriptionAvailable'=>array(0x2a,'byte')
	);

	public const array REASONS = array(
		0x80=>'Unspecified error',0x81=>'Malformed packet',0x82=>'Protocol error',0x83=>'Implementation specific error',0x84=>'Unsupported protocol version',0x85=>'Client identifier not valid',0x86=>'Bad user name or password',0x87=>'Not authorized',0x88=>'Server unavailable',0x89=>'Server busy',0x8a=>'Banned',0x8b=>'Server shutting down',0x8c=>'Bad authentication method',0x8d=>'Keep alive timeout',0x8e=>'Session taken over',0x8f=>'Topic filter invalid',0x90=>'Topic name invalid',0x91=>'Packet identifier in use',0x92=>'Packet identifier not found',0x93=>'Receive maximum exceeded',0x94=>'Topic alias invalid',0x95=>'Packet too large',0x96=>'Message rate too high',0x97=>'Quota exceeded',0x98=>'Administrative action',0x99=>'Payload format invalid',0x9a=>'Retain not supported',0x9b=>'QoS not supported',0x9c=>'Use another server',0x9d=>'Server moved',0x9e=>'Shared subscriptions not supported',0x9f=>'Connection rate exceeded',0xa0=>'Maximum connect time',0xa1=>'Subscription identifiers not supported',0xa2=>'Wildcard subscriptions not supported'
	);

	public const array REFUSALS = array(1=>'Unacceptable protocol version',2=>'Identifier rejected',3=>'Server unavailable',4=>'Bad user name or password',5=>'Not authorized');

	private int $offset = 0;

	public function __construct(public readonly int $type,public readonly int $flags,private readonly string $body){
	}
	public static function build(int $type,int $flags,string $body) : string {
		return chr($type << 4 | $flags).self::varint(strlen($body)).$body;
	}
	public static function varint(int $value) : string {
		if($value < 0 or $value > 268435455){
			throw new MessagingError('The packet of '.$value.' bytes is too large');
		}
		$encoded = strval(null);
		do {
			$byte = $value & 0x7f;
			$value >>= 7;
			$encoded .= chr($value > 0 ? $byte | 0x80 : $byte);
		} while($value > 0);
		return $encoded;
	}
	public static function string(string $value) : string {
		if(strlen($value) > 65535){
			throw new MessagingError('The string of '.strlen($value).' bytes is too long');
		}
		return pack('n',strlen($value)).$value;
	}
	public static function properties(array $properties) : string {
		$encoded = strval(null);
		foreach($properties as $name => $value){
			list($id,$kind) = self::PROPERTIES[$name] ?? throw new MessagingError('The property '.$name.' is not known');
			if(is_null($value)){
				continue;
			}
			switch($kind){
				case 'byte':
					$encoded .= chr($id).chr(intval($value));
					break;
				case 'short':
					$encoded .= chr($id).pack('n',intval($value));
					break;
				case 'int':
					$encoded .= chr($id).pack('N',intval($value));
					break;
				case 'varint':
					foreach((array) $value as $item){
						$encoded .= chr($id).self::varint(intval($item));
					}
					break;
				case 'string':
				case 'binary':
					$encoded .= chr($id).self::string(strval($value));
					break;
				case 'pairs':
					foreach((array) $value as $key => $items){
						foreach((array) $items as $item){
							$encoded .= chr($id).self::string(strval($key)).self::string(strval($item));
						}
					}
					break;
			}
		}
		return self::varint(strlen($encoded)).$encoded;
	}
	public static function matches(string $filter,string $topic) : bool {
		if(str_starts_with($filter,'$share/')){
			$filter = strval(substr($filter,intval(strpos($filter,chr(47),7)) + 1));
		}
		if(str_starts_with($topic,chr(36)) and (str_starts_with($filter,chr(43)) or str_starts_with($filter,chr(35)))){
			return false;
		}
		$filters = explode(chr(47),$filter);
		$levels = explode(chr(47),$topic);
		foreach($filters as $index => $part){
			if($part === chr(35)){
				return true;
			} else if(array_key_exists($index,$levels) === false or ($part !== chr(43) and $part !== $levels[$index])){
				return false;
			}
		}
		return count($filters) === count($levels);
	}
	public static function filter(string $filter) : string {
		$plain = str_starts_with($filter,'$share/') ? strval(substr($filter,intval(strpos($filter,chr(47),7)) + 1)) : $filter;
		$parts = explode(chr(47),$plain);
		foreach($parts as $index => $part){
			if($plain === strval(null) or str_contains($plain,chr(0)) or strlen($filter) > 65535 or (str_contains($part,chr(35)) and ($part !== chr(35) or $index !== count($parts) - 1)) or (str_contains($part,chr(43)) and $part !== chr(43))){
				throw new MessagingError('The topic filter '.json_encode($filter).' is not valid');
			}
		}
		return $filter;
	}
	public static function topic(string $topic) : string {
		if($topic === strval(null) or strlen($topic) > 65535 or preg_match('/[#+\x00]/',$topic) === 1){
			throw new MessagingError('The topic '.json_encode($topic).' is not valid');
		}
		return $topic;
	}
	public static function reason(int $code) : string {
		return self::REASONS[$code] ?? 'Reason code '.$code;
	}
	public function byte() : int {
		return ord($this->take(1));
	}
	public function short() : int {
		return unpack('n',$this->take(2))[1];
	}
	public function int() : int {
		return unpack('N',$this->take(4))[1];
	}
	public function text() : string {
		return $this->take($this->short());
	}
	public function number() : int {
		$value = 0;
		for($shift = 0;$shift < 28;$shift += 7){
			$byte = $this->byte();
			$value |= ($byte & 0x7f) << $shift;
			if(($byte & 0x80) === 0){
				return $value;
			}
		}
		throw new MessagingError('The packet has a number that can not be read');
	}
	public function rest() : string {
		$data = strval(substr($this->body,$this->offset));
		$this->offset = strlen($this->body);
		return $data;
	}
	public function remaining() : int {
		return strlen($this->body) - $this->offset;
	}
	public function props() : array {
		static $names = null;
		$names ??= array_column(array_map(static fn(string $name,array $entry) : array => array($entry[0],array($name,$entry[1])),array_keys(self::PROPERTIES),self::PROPERTIES),1,0);
		$properties = array();
		$end = $this->number();
		$end += $this->offset;
		if($end > strlen($this->body)){
			throw new MessagingError('The packet properties are longer than the packet');
		}
		while($this->offset < $end){
			list($name,$kind) = $names[$this->byte()] ?? throw new MessagingError('The packet has a property that is not known');
			switch($kind){
				case 'byte':
					$properties[$name] = $this->byte();
					break;
				case 'short':
					$properties[$name] = $this->short();
					break;
				case 'int':
					$properties[$name] = $this->int();
					break;
				case 'varint':
					$properties[$name] = array_merge($properties[$name] ?? array(),array($this->number()));
					break;
				case 'string':
				case 'binary':
					$properties[$name] = $this->text();
					break;
				case 'pairs':
					$key = $this->text();
					$value = $this->text();
					if(array_key_exists($key,$properties[$name] ?? array())){
						$properties[$name][$key] = array_merge((array) $properties[$name][$key],array($value));
					} else {
						$properties[$name][$key] = $value;
					}
					break;
			}
		}
		return $properties;
	}
	private function take(int $length) : string {
		if($length < 0 or $this->offset + $length > strlen($this->body)){
			throw new MessagingError('The packet is shorter than expected');
		}
		$data = substr($this->body,$this->offset,$length);
		$this->offset += $length;
		return $data;
	}
}

?>