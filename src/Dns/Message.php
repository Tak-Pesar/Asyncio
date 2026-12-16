<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Dns;

final class Message {
	public const int NOERROR = 0;
	public const int FORMERR = 1;
	public const int SERVFAIL = 2;
	public const int NXDOMAIN = 3;
	public const int NOTIMP = 4;
	public const int REFUSED = 5;
	public const array CODES = array(0=>'NOERROR',1=>'FORMERR',2=>'SERVFAIL',3=>'NXDOMAIN',4=>'NOTIMP',5=>'REFUSED',6=>'YXDOMAIN',7=>'YXRRSET',8=>'NXRRSET',9=>'NOTAUTH',10=>'NOTZONE',16=>'BADVERS');

	public int $id = 0;
	public bool $response = false;
	public int $opcode = 0;
	public bool $authoritative = false;
	public bool $truncated = false;
	public bool $recursionDesired = true;
	public bool $recursionAvailable = false;
	public bool $authenticated = false;
	public bool $checkingDisabled = false;
	public int $rcode = 0;
	public array $questions = array();
	public array $answers = array();
	public array $authority = array();
	public array $additional = array();
	public ? array $edns = null;

	public static function query(string $name,int | string $type,bool $recursion = true,int $udpSize = 1232,bool $dnssec = false,bool $checkingDisabled = false) : self {
		$message = new self;
		$message->id = random_int(0,0xffff);
		$message->recursionDesired = $recursion;
		$message->checkingDisabled = $checkingDisabled;
		$message->authenticated = $dnssec;
		$message->questions []= array('name'=>strtolower(rtrim($name,chr(46))),'type'=>Record::type($type),'class'=>1);
		if($udpSize > 0){
			$message->edns = array('size'=>max(512,min($udpSize,65535)),'do'=>$dnssec,'version'=>0,'options'=>array());
		}
		return $message;
	}
	public function reply(int $rcode = self::NOERROR) : self {
		$message = new self;
		$message->id = $this->id;
		$message->response = true;
		$message->opcode = $this->opcode;
		$message->recursionDesired = $this->recursionDesired;
		$message->recursionAvailable = true;
		$message->rcode = $rcode;
		$message->questions = $this->questions;
		if(is_null($this->edns) === false){
			$message->edns = array('size'=>1232,'do'=>$this->edns['do'],'version'=>0,'options'=>array());
		}
		return $message;
	}
	public function getCodeName() : string {
		return self::CODES[$this->rcode] ?? 'RCODE'.$this->rcode;
	}
	public function encode(int $limit = 0) : string {
		$sections = array($this->answers,$this->authority,$this->additional);
		while(true){
			$flags = intval($this->response) << 15 | ($this->opcode & 0xf) << 11 | intval($this->authoritative) << 10 | intval($this->truncated) << 9 | intval($this->recursionDesired) << 8 | intval($this->recursionAvailable) << 7 | intval($this->authenticated) << 5 | intval($this->checkingDisabled) << 4 | ($this->rcode & 0xf);
			$data = pack('n6',$this->id,$flags,count($this->questions),count($sections[0]),count($sections[1]),count($sections[2]) + intval(is_null($this->edns) === false));
			foreach($this->questions as $question){
				$data .= self::encodeName($question['name']).pack('n2',$question['type'],$question['class'] ?? 1);
			}
			foreach($sections as $section){
				foreach($section as $record){
					$data .= self::encodeName($record->name).pack('nnNn',$record->type,$record->class,$record->ttl,strlen($record->raw)).$record->raw;
				}
			}
			if(is_null($this->edns) === false){
				$options = strval(null);
				foreach($this->edns['options'] ?? array() as $code => $value){
					$options .= pack('n2',$code,strlen($value)).$value;
				}
				$data .= chr(0).pack('nnNn',Record::OPT,$this->edns['size'],(($this->rcode >> 4) & 0xff) << 24 | ($this->edns['version'] ?? 0) << 16 | (empty($this->edns['do']) ? 0 : 0x8000),strlen($options)).$options;
			}
			if($limit > 0 and strlen($data) > $limit and $this->truncated === false){
				$this->truncated = true;
				$sections = array(array(),array(),array());
			} else {
				return $data;
			}
		}
	}
	public static function decode(string $data) : self {
		if(strlen($data) < 12){
			throw new DnsError('The DNS message is shorter than its header');
		}
		$header = unpack('nid/nflags/nquestions/nanswers/nauthority/nadditional',$data);
		$message = new self;
		$message->id = $header['id'];
		$flags = $header['flags'];
		$message->response = boolval($flags & 0x8000);
		$message->opcode = ($flags >> 11) & 0xf;
		$message->authoritative = boolval($flags & 0x0400);
		$message->truncated = boolval($flags & 0x0200);
		$message->recursionDesired = boolval($flags & 0x0100);
		$message->recursionAvailable = boolval($flags & 0x0080);
		$message->authenticated = boolval($flags & 0x0020);
		$message->checkingDisabled = boolval($flags & 0x0010);
		$message->rcode = $flags & 0xf;
		$offset = 12;
		$length = strlen($data);
		for($i = 0;$i < $header['questions'];$i++){
			$name = self::decodeName($data,$offset);
			if($offset + 4 > $length){
				throw new DnsError('The DNS question is truncated');
			}
			$fields = unpack('ntype/nclass',$data,$offset);
			$offset += 4;
			$message->questions []= array('name'=>$name,'type'=>$fields['type'],'class'=>$fields['class']);
		}
		foreach(array('answers','authority','additional') as $section){
			for($i = 0;$i < $header[$section];$i++){
				if($offset >= $length and $message->truncated){
					break 2;
				}
				$name = self::decodeName($data,$offset);
				if($offset + 10 > $length){
					throw new DnsError('The DNS record is truncated');
				}
				$fields = unpack('ntype/nclass/Nttl/nlength',$data,$offset);
				$offset += 10;
				if($offset + $fields['length'] > $length){
					throw new DnsError('The DNS record data is truncated');
				}
				if($fields['type'] === Record::OPT){
					$options = array();
					for($position = $offset;$position + 4 <= $offset + $fields['length'];$position += 4 + $option['size']){
						$option = unpack('ncode/nsize',$data,$position);
						$options[$option['code']] = substr($data,$position + 4,$option['size']);
					}
					$message->edns = array('size'=>$fields['class'],'do'=>boolval($fields['ttl'] & 0x8000),'version'=>($fields['ttl'] >> 16) & 0xff,'options'=>$options);
					$message->rcode |= (($fields['ttl'] >> 24) & 0xff) << 4;
				} else {
					list($value,$raw) = Record::unpack($fields['type'],$data,$offset,$fields['length']);
					$message->$section []= new Record($name,$fields['type'],$fields['ttl'] & 0x7fffffff,$value,$raw,$fields['class']);
				}
				$offset += $fields['length'];
			}
		}
		return $message;
	}
	public static function encodeName(string $name) : string {
		$name = rtrim($name,chr(46));
		if($name === strval(null)){
			return chr(0);
		}
		$data = strval(null);
		foreach(explode(chr(46),$name) as $label){
			$size = strlen($label);
			if($size === 0 or $size > 63){
				throw new \InvalidArgumentException('Invalid DNS label in '.$name);
			}
			$data .= chr($size).$label;
		}
		if(strlen($data) > 254){
			throw new \InvalidArgumentException('The DNS name is longer than 255 bytes');
		}
		return $data.chr(0);
	}
	public static function decodeName(string $data,int & $offset,? int $limit = null) : string {
		$labels = array();
		$length = strlen($data);
		$position = $offset;
		$jumped = false;
		$size = 0;
		$floor = $offset;
		while(true){
			if($position >= $length){
				throw new DnsError('The DNS name runs past the end of the message');
			}
			$byte = ord($data[$position]);
			if($byte === 0){
				$position++;
				break;
			} else if(($byte & 0xc0) === 0xc0){
				if($position + 1 >= $length){
					throw new DnsError('The DNS compression pointer is truncated');
				}
				$target = (($byte & 0x3f) << 8) | ord($data[$position + 1]);
				if($target >= $floor){
					throw new DnsError('The DNS compression pointer does not point backwards');
				}
				if($jumped === false){
					$offset = $position + 2;
					$jumped = true;
				}
				$floor = $target;
				$position = $target;
			} else if(($byte & 0xc0) !== 0){
				throw new DnsError('Unsupported DNS label type');
			} else {
				if($position + 1 + $byte > $length){
					throw new DnsError('The DNS label runs past the end of the message');
				}
				$size += $byte + 1;
				if($size > 254){
					throw new DnsError('The DNS name is longer than 255 bytes');
				}
				$labels []= substr($data,$position + 1,$byte);
				$position += $byte + 1;
			}
		}
		if($jumped === false){
			$offset = $position;
		}
		if(is_null($limit) === false and $offset > $limit){
			throw new DnsError('The DNS name runs past the end of its record');
		}
		return strtolower(implode(chr(46),$labels));
	}
}

?>