<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Dns;

final class Record {
	public const int A = 1;
	public const int NS = 2;
	public const int CNAME = 5;
	public const int SOA = 6;
	public const int PTR = 12;
	public const int MX = 15;
	public const int TXT = 16;
	public const int AAAA = 28;
	public const int SRV = 33;
	public const int NAPTR = 35;
	public const int DNAME = 39;
	public const int OPT = 41;
	public const int DS = 43;
	public const int SSHFP = 44;
	public const int RRSIG = 46;
	public const int NSEC = 47;
	public const int DNSKEY = 48;
	public const int NSEC3 = 50;
	public const int TLSA = 52;
	public const int SVCB = 64;
	public const int HTTPS = 65;
	public const int SPF = 99;
	public const int ANY = 255;
	public const int CAA = 257;
	public const array NAMES = array(1=>'A',2=>'NS',5=>'CNAME',6=>'SOA',12=>'PTR',15=>'MX',16=>'TXT',28=>'AAAA',33=>'SRV',35=>'NAPTR',39=>'DNAME',41=>'OPT',43=>'DS',44=>'SSHFP',46=>'RRSIG',47=>'NSEC',48=>'DNSKEY',50=>'NSEC3',52=>'TLSA',64=>'SVCB',65=>'HTTPS',99=>'SPF',255=>'ANY',257=>'CAA');

	public function __construct(public readonly string $name,public readonly int $type,public readonly int $ttl,public readonly mixed $data,public readonly string $raw = '',public readonly int $class = 1){
	}
	public static function create(string $name,int | string $type,int $ttl,mixed $data) : self {
		$type = self::type($type);
		return new self(strtolower(rtrim($name,chr(46))),$type,$ttl,$data,self::pack($type,$data));
	}
	public static function type(int | string $type) : int {
		if(is_int($type)){
			return $type;
		}
		$type = strtoupper(trim($type));
		$found = array_search($type,self::NAMES,true);
		if($found !== false){
			return $found;
		} else if(preg_match('/^TYPE(\d+)$/',$type,$match)){
			return intval($match[1]);
		} else {
			throw new \InvalidArgumentException('Unknown DNS record type '.$type.' !');
		}
	}
	public static function label(int $type) : string {
		return self::NAMES[$type] ?? 'TYPE'.$type;
	}
	public function getTypeName() : string {
		return self::label($this->type);
	}
	public static function pack(int $type,mixed $data) : string {
		switch($type){
			case self::A:
			case self::AAAA:
				$binary = @inet_pton(strval($data));
				if($binary === false or strlen($binary) !== ($type === self::A ? 4 : 16)){
					throw new \InvalidArgumentException('Invalid address for a '.self::label($type).' record');
				}
				return $binary;
			case self::NS:
			case self::CNAME:
			case self::PTR:
			case self::DNAME:
				return Message::encodeName(strval($data));
			case self::MX:
				return pack('n',$data['preference']).Message::encodeName($data['exchange']);
			case self::TXT:
			case self::SPF:
				$binary = strval(null);
				foreach(is_array($data) ? $data : str_split(strval($data),255) as $part){
					$binary .= chr(strlen($part)).$part;
				}
				return $binary;
			case self::SOA:
				return Message::encodeName($data['mname']).Message::encodeName($data['rname']).pack('N5',$data['serial'],$data['refresh'],$data['retry'],$data['expire'],$data['minimum']);
			case self::SRV:
				return pack('n3',$data['priority'],$data['weight'],$data['port']).Message::encodeName($data['target']);
			case self::CAA:
				return chr($data['flags']).chr(strlen($data['tag'])).$data['tag'].$data['value'];
			case self::DS:
				return pack('nCC',$data['keyTag'],$data['algorithm'],$data['digestType']).hex2bin($data['digest']);
			case self::DNSKEY:
				return pack('nCC',$data['flags'],$data['protocol'] ?? 3,$data['algorithm']).$data['key'];
			case self::RRSIG:
				return pack('nCCNNNn',$data['typeCovered'],$data['algorithm'],$data['labels'],$data['originalTtl'],$data['expiration'],$data['inception'],$data['keyTag']).Message::encodeName($data['signer']).$data['signature'];
			case self::TLSA:
				return pack('CCC',$data['usage'],$data['selector'],$data['matching']).hex2bin($data['data']);
			default:
				return strval($data);
		}
	}
	public static function unpack(int $type,string $message,int $offset,int $length) : array {
		$end = $offset + $length;
		$raw = substr($message,$offset,$length);
		$need = static function(int $bytes) use($length,$type) : void {
			if($length < $bytes){
				throw new DnsError('Malformed '.self::label($type).' record');
			}
		};
		switch($type){
			case self::A:
				$need(4);
				return array($length === 4 ? inet_ntop($raw) : throw new DnsError('Malformed A record'),$raw);
			case self::AAAA:
				$need(16);
				return array($length === 16 ? inet_ntop($raw) : throw new DnsError('Malformed AAAA record'),$raw);
			case self::NS:
			case self::CNAME:
			case self::PTR:
			case self::DNAME:
				$name = Message::decodeName($message,$offset,$end);
				return array($name,Message::encodeName($name));
			case self::MX:
				$need(3);
				$preference = unpack('n',$raw)[1];
				$offset += 2;
				$exchange = Message::decodeName($message,$offset,$end);
				return array(array('preference'=>$preference,'exchange'=>$exchange),pack('n',$preference).Message::encodeName($exchange));
			case self::TXT:
			case self::SPF:
				$parts = array();
				for($position = 0;$position < $length;$position += $size + 1){
					$size = ord($raw[$position]);
					if($position + 1 + $size > $length){
						throw new DnsError('Malformed TXT record');
					}
					$parts []= substr($raw,$position + 1,$size);
				}
				return array($parts,$raw);
			case self::SOA:
				$mname = Message::decodeName($message,$offset,$end);
				$rname = Message::decodeName($message,$offset,$end);
				if($offset + 20 > $end){
					throw new DnsError('Malformed SOA record');
				}
				$numbers = unpack('Nserial/Nrefresh/Nretry/Nexpire/Nminimum',$message,$offset);
				return array(array('mname'=>$mname,'rname'=>$rname) + $numbers,Message::encodeName($mname).Message::encodeName($rname).substr($message,$offset,20));
			case self::SRV:
				$need(7);
				$fields = unpack('npriority/nweight/nport',$raw);
				$offset += 6;
				$target = Message::decodeName($message,$offset,$end);
				return array($fields + array('target'=>$target),substr($raw,0,6).Message::encodeName($target));
			case self::NAPTR:
				$need(7);
				$fields = unpack('norder/npreference',$raw);
				$position = 4;
				foreach(array('flags','service','regexp') as $field){
					$size = ord($raw[$position] ?? throw new DnsError('Malformed NAPTR record'));
					$fields[$field] = substr($raw,$position + 1,$size);
					$position += $size + 1;
				}
				$offset += $position;
				$fields['replacement'] = Message::decodeName($message,$offset,$end);
				return array($fields,substr($raw,0,$position).Message::encodeName($fields['replacement']));
			case self::CAA:
				$need(2);
				$size = ord($raw[1]);
				return array(array('flags'=>ord($raw[0]),'tag'=>substr($raw,2,$size),'value'=>substr($raw,2 + $size)),$raw);
			case self::DS:
				$need(4);
				return array(unpack('nkeyTag/Calgorithm/CdigestType',$raw) + array('digest'=>bin2hex(substr($raw,4))),$raw);
			case self::DNSKEY:
				$need(4);
				return array(unpack('nflags/Cprotocol/Calgorithm',$raw) + array('key'=>substr($raw,4),'keyTag'=>Dnssec::keyTag($raw)),$raw);
			case self::RRSIG:
				$need(18);
				$fields = unpack('ntypeCovered/Calgorithm/Clabels/NoriginalTtl/Nexpiration/Ninception/nkeyTag',$raw);
				$offset += 18;
				$fields['signer'] = Message::decodeName($message,$offset,$end);
				$fields['signature'] = substr($message,$offset,$end - $offset);
				return array($fields,substr($raw,0,18).Message::encodeName($fields['signer']).$fields['signature']);
			case self::NSEC:
				$next = Message::decodeName($message,$offset,$end);
				return array(array('next'=>$next,'types'=>self::bitmap(substr($message,$offset,$end - $offset))),$raw);
			case self::NSEC3:
				$need(5);
				$fields = unpack('Calgorithm/Cflags/niterations/Csize',$raw);
				$salt = substr($raw,5,$fields['size']);
				$position = 5 + $fields['size'];
				$size = ord($raw[$position] ?? throw new DnsError('Malformed NSEC3 record'));
				$hash = substr($raw,$position + 1,$size);
				return array(array('algorithm'=>$fields['algorithm'],'flags'=>$fields['flags'],'iterations'=>$fields['iterations'],'salt'=>bin2hex($salt),'next'=>bin2hex($hash),'types'=>self::bitmap(substr($raw,$position + 1 + $size))),$raw);
			case self::TLSA:
				$need(3);
				return array(unpack('Cusage/Cselector/Cmatching',$raw) + array('data'=>bin2hex(substr($raw,3))),$raw);
			case self::SSHFP:
				$need(2);
				return array(unpack('Calgorithm/Ctype',$raw) + array('fingerprint'=>bin2hex(substr($raw,2))),$raw);
			case self::SVCB:
			case self::HTTPS:
				$need(3);
				$priority = unpack('n',$raw)[1];
				$offset += 2;
				$target = Message::decodeName($message,$offset,$end);
				$parameters = array();
				while($offset + 4 <= $end){
					$header = unpack('nkey/nsize',$message,$offset);
					$value = substr($message,$offset + 4,$header['size']);
					$offset += 4 + $header['size'];
					$parameters[$header['key']] = match($header['key']){
						1 => self::strings($value),
						3 => unpack('n',str_pad($value,2,chr(0)))[1],
						4 => array_map(inet_ntop(...),strlen($value) % 4 === 0 ? str_split($value,4) : array()),
						6 => array_map(inet_ntop(...),strlen($value) % 16 === 0 ? str_split($value,16) : array()),
						default => $value
					};
				}
				return array(array('priority'=>$priority,'target'=>$target,'parameters'=>$parameters),$raw);
			default:
				return array($raw,$raw);
		}
	}
	private static function strings(string $value) : array {
		$parts = array();
		for($position = 0;$position < strlen($value);$position += $size + 1){
			$size = ord($value[$position]);
			$parts []= substr($value,$position + 1,$size);
		}
		return $parts;
	}
	private static function bitmap(string $value) : array {
		$types = array();
		for($position = 0;$position + 2 <= strlen($value);$position += 2 + $size){
			$window = ord($value[$position]);
			$size = ord($value[$position + 1]);
			foreach(str_split(substr($value,$position + 2,$size)) as $index => $byte){
				for($bit = 0;$bit < 8;$bit++){
					if(ord($byte) & (0x80 >> $bit)){
						$types []= $window * 256 + $index * 8 + $bit;
					}
				}
			}
		}
		return $types;
	}
	public function __toString() : string {
		$data = match(true){
			is_array($this->data) and array_is_list($this->data) => implode(chr(32),array_map(static fn(mixed $part) : string => is_scalar($part) ? strval($part) : json_encode($part),$this->data)),
			is_array($this->data) => implode(chr(32),array_map(static fn(mixed $part) : string => is_string($part) ? (preg_match('~[^\x20-\x7e]~',$part) ? bin2hex($part) : $part) : (is_scalar($part) ? strval($part) : json_encode($part)),$this->data)),
			default => preg_match('~[^\x20-\x7e]~',strval($this->data)) ? bin2hex(strval($this->data)) : strval($this->data)
		};
		return $this->name.chr(46).chr(32).$this->ttl.' IN '.$this->getTypeName().chr(32).$data;
	}
}

?>