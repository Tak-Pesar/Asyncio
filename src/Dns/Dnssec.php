<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Dns;

final class Dnssec {
	public const array ALGORITHMS = array(5=>'RSASHA1',7=>'RSASHA1-NSEC3-SHA1',8=>'RSASHA256',10=>'RSASHA512',13=>'ECDSAP256SHA256',14=>'ECDSAP384SHA384',15=>'ED25519');
	public const array ANCHORS = array(
		array('keyTag'=>20326,'algorithm'=>8,'digestType'=>2,'digest'=>'e06d44b80b8f1d39a95c0b0d7c65d08458e880409bbc683457104237c7f8ec8d'),
		array('keyTag'=>38696,'algorithm'=>8,'digestType'=>2,'digest'=>'683d2d0acb8c9b712a1948b27f741219298d0a450d612c483af444a4c0fb2b16')
	);

	public static function supported() : array {
		$algorithms = array();
		if(extension_loaded('openssl')){
			$algorithms = array(5=>'RSASHA1',7=>'RSASHA1-NSEC3-SHA1',8=>'RSASHA256',10=>'RSASHA512',13=>'ECDSAP256SHA256',14=>'ECDSAP384SHA384');
		}
		if(function_exists('sodium_crypto_sign_verify_detached')){
			$algorithms[15] = 'ED25519';
		}
		return $algorithms;
	}
	public static function keyTag(string $rdata) : int {
		$sum = 0;
		foreach(str_split($rdata) as $index => $byte){
			$sum += $index & 1 ? ord($byte) : ord($byte) << 8;
		}
		return ($sum + (($sum >> 16) & 0xffff)) & 0xffff;
	}
	public static function digest(string $owner,string $rdata,int $type) : ? string {
		$algorithm = match($type){
			1 => 'sha1',
			2 => 'sha256',
			4 => 'sha384',
			default => null
		};
		return is_null($algorithm) ? null : hash($algorithm,Message::encodeName(strtolower($owner)).$rdata);
	}
	public static function matches(Record $key,array $ds) : bool {
		if($key->type !== Record::DNSKEY or ($key->data['flags'] & 0x0100) === 0 or $key->data['protocol'] !== 3){
			return false;
		} else if($key->data['keyTag'] !== $ds['keyTag'] or $key->data['algorithm'] !== $ds['algorithm']){
			return false;
		} else {
			$digest = self::digest($key->name,$key->raw,$ds['digestType']);
			return is_null($digest) === false and hash_equals($digest,strtolower($ds['digest']));
		}
	}
	public static function signedData(array $records,Record $signature) : string {
		$fields = $signature->data;
		$owner = strtolower(current($records)->name);
		$labels = $owner === strval(null) ? array() : explode(chr(46),$owner);
		if(count($labels) > $fields['labels']){
			$owner = implode(chr(46),array_merge(array(chr(42)),array_slice($labels,count($labels) - $fields['labels'])));
		}
		$name = Message::encodeName($owner);
		$data = substr($signature->raw,0,18).Message::encodeName(strtolower($fields['signer']));
		$values = array_unique(array_map(self::canonical(...),$records));
		usort($values,strcmp(...));
		foreach($values as $raw){
			$data .= $name.pack('nnNn',$fields['typeCovered'],1,$fields['originalTtl'],strlen($raw)).$raw;
		}
		return $data;
	}
	public static function canonical(Record $record) : string {
		return match($record->type){
			Record::NS , Record::CNAME , Record::PTR , Record::DNAME => strtolower($record->raw),
			Record::MX => substr($record->raw,0,2).strtolower(substr($record->raw,2)),
			Record::SRV => substr($record->raw,0,6).strtolower(substr($record->raw,6)),
			Record::SOA => strtolower(substr($record->raw,0,-20)).substr($record->raw,-20),
			default => $record->raw
		};
	}
	public static function verify(array $records,Record $signature,array $keys,? int $now = null) : bool {
		$fields = $signature->data;
		$now ??= time();
		if(empty($records) or $signature->type !== Record::RRSIG or $fields['typeCovered'] !== current($records)->type){
			return false;
		}
		if($now > $fields['expiration'] or $now < $fields['inception']){
			return false;
		}
		$data = self::signedData($records,$signature);
		foreach($keys as $key){
			if($key->type === Record::DNSKEY and $key->data['keyTag'] === $fields['keyTag'] and $key->data['algorithm'] === $fields['algorithm'] and strtolower($key->name) === strtolower($fields['signer']) and ($key->data['flags'] & 0x0100) and $key->data['protocol'] === 3){
				if(self::check($fields['algorithm'],$key->data['key'],$data,$fields['signature'])){
					return true;
				}
			}
		}
		return false;
	}
	private static function check(int $algorithm,string $key,string $data,string $signature) : bool {
		try {
			switch($algorithm){
				case 5:
				case 7:
				case 8:
				case 10:
					if(extension_loaded('openssl') === false or strlen($key) < 3){
						return false;
					}
					$size = ord($key[0]);
					$offset = 1;
					if($size === 0){
						$size = unpack('n',$key,1)[1];
						$offset = 3;
					}
					$exponent = substr($key,$offset,$size);
					$modulus = substr($key,$offset + $size);
					$der = self::sequence(self::sequence(hex2bin('06092a864886f70d010101').hex2bin('0500')).self::bits(self::sequence(self::integer($modulus).self::integer($exponent))));
					return openssl_verify($data,$signature,self::pem($der),match($algorithm){
						8 => OPENSSL_ALGO_SHA256,
						10 => OPENSSL_ALGO_SHA512,
						default => OPENSSL_ALGO_SHA1
					}) === 1;
				case 13:
				case 14:
					$size = $algorithm === 13 ? 32 : 48;
					if(extension_loaded('openssl') === false or strlen($key) !== $size * 2 or strlen($signature) !== $size * 2){
						return false;
					}
					$curve = $algorithm === 13 ? hex2bin('06082a8648ce3d030107') : hex2bin('06052b81040022');
					$der = self::sequence(self::sequence(hex2bin('06072a8648ce3d0201').$curve).self::bits(chr(4).$key));
					$encoded = self::sequence(self::integer(substr($signature,0,$size)).self::integer(substr($signature,$size)));
					return openssl_verify($data,$encoded,self::pem($der),$algorithm === 13 ? OPENSSL_ALGO_SHA256 : OPENSSL_ALGO_SHA384) === 1;
				case 15:
					if(function_exists('sodium_crypto_sign_verify_detached') === false or strlen($key) !== 32 or strlen($signature) !== 64){
						return false;
					}
					return sodium_crypto_sign_verify_detached($signature,$data,$key);
				default:
					return false;
			}
		} catch(\Throwable){
			return false;
		}
	}
	private static function pem(string $der) : string {
		return '-----BEGIN PUBLIC KEY-----'.chr(10).chunk_split(base64_encode($der),64,chr(10)).'-----END PUBLIC KEY-----'.chr(10);
	}
	private static function length(int $length) : string {
		if($length < 0x80){
			return chr($length);
		}
		$bytes = ltrim(pack('N',$length),chr(0));
		return chr(0x80 | strlen($bytes)).$bytes;
	}
	private static function sequence(string $content) : string {
		return chr(0x30).self::length(strlen($content)).$content;
	}
	private static function bits(string $content) : string {
		return chr(0x03).self::length(strlen($content) + 1).chr(0).$content;
	}
	private static function integer(string $bytes) : string {
		$bytes = ltrim($bytes,chr(0));
		if($bytes === strval(null) or ord($bytes[0]) & 0x80){
			$bytes = chr(0).$bytes;
		}
		return chr(0x02).self::length(strlen($bytes)).$bytes;
	}
}

?>