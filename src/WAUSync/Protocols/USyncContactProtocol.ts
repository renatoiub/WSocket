import { USyncQueryProtocol } from '../../Types/USync'
import { assertNodeErrorFree, BinaryNode } from '../../WABinary'
import { USyncUser } from '../USyncUser'

export class USyncContactProtocol implements USyncQueryProtocol {
	name = 'contact'
	private addressingMode?: 'pn' | 'lid'

	constructor(addressingMode?: 'pn' | 'lid') {
		this.addressingMode = addressingMode
	}

	getQueryElement(): BinaryNode {
		return {
			tag: 'contact',
			attrs: this.addressingMode ? { addressing_mode: this.addressingMode } : {}
		}
	}

	getUserElement(user: USyncUser): BinaryNode {
		//TODO: Implement type / username fields (not yet supported)
		return {
			tag: 'contact',
			attrs: {},
			content: user.phone
		}
	}

	parser(node: BinaryNode): boolean {
		if (node.tag === 'contact') {
			assertNodeErrorFree(node)
			return node?.attrs?.type === 'in'
		}

		return false
	}
}
